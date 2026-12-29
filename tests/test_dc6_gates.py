from unittest.mock import Mock

import pyarrow.parquet as pq
import pytest
from elasticsearch import helpers
from pyarrow import fs

from taxi.jobs import dc6_gates as dc
from taxi.jobs.dc6_gates import evaluate, load_rules, psi

RULES = {
    "required_columns": ["fare_amount"],
    "null_rate": {"warn": 0.01, "error": 0.05},
    "flag_rates": {"bad_amount": {"warn": 0.02, "error": 0.1}},
    "histograms": {"trip_distance": [1, 5]},
    "psi": {"baseline_months": 2, "limit": {"warn": 0.1, "error": 0.25}},
    "psi_exempt": [{"period": "2020-04", "reason": "COVID"}],
}


def prof(rows=1000, bad=0, nulls=0, hist=(300, 400, 300)):
    return {
        "rows": rows,
        "flags": {"bad_amount": bad},
        "nulls": {"fare_amount": nulls},
        "hist": {"trip_distance": list(hist)},
    }


def levels(checks, period, check):
    return [c["level"] for c in checks if c["period"] == period and c["check"] == check]


def test_psi_zero_for_same_distribution_and_grows_with_shift():
    assert psi([10, 20, 30], [1, 2, 3]) == pytest.approx(0.0, abs=1e-9)
    assert psi([300, 400, 300], [900, 50, 50]) > 0.25


def test_flag_and_null_levels():
    profiles = {
        ("2023-01", "tlc"): prof(bad=10),
        ("2023-02", "tlc"): prof(bad=50, nulls=20),
        ("2023-03", "tlc"): prof(bad=200, nulls=100),
    }
    checks = evaluate(profiles, RULES)
    assert levels(checks, "2023-01", "flag:bad_amount") == ["ok"]
    assert levels(checks, "2023-02", "flag:bad_amount") == ["warn"]
    assert levels(checks, "2023-03", "flag:bad_amount") == ["error"]
    assert levels(checks, "2023-02", "null:fare_amount") == ["warn"]
    assert levels(checks, "2023-03", "null:fare_amount") == ["error"]


def test_psi_uses_previous_months_of_same_source_and_exemptions():
    shifted = (900, 50, 50)
    profiles = {
        ("2020-01", "tlc"): prof(),
        ("2020-02", "tlc"): prof(),
        ("2020-03", "tlc"): prof(hist=shifted),
        ("2020-04", "tlc"): prof(hist=(50, 50, 900)),
        ("2020-03", "curb"): prof(hist=shifted),
    }
    checks = evaluate(profiles, RULES)
    assert levels(checks, "2020-02", "psi:trip_distance") == []  # chưa đủ 2 tháng nền
    assert levels(checks, "2020-03", "psi:trip_distance") == ["error"]
    # tháng được miễn: chỉ còn warn
    assert levels(checks, "2020-04", "psi:trip_distance") == ["warn"]
    # nguồn khác không có lịch sử thì không so PSI
    assert not [c for c in checks if c["source"] == "curb" and c["check"].startswith("psi")]


def test_empty_partition_is_error():
    checks = evaluate({("2023-01", "tlc"): prof(rows=0)}, RULES)
    assert levels(checks, "2023-01", "rows") == ["error"]


def test_repo_rules_load():
    rules = load_rules()
    assert {"required_columns", "flag_rates", "histograms", "psi"} <= set(rules)


def test_source_overrides_and_min_rows():
    rules = {
        **RULES,
        "min_rows": 500,
        "source_flag_rates": {"mh": {"bad_amount": {"warn": None, "error": None}}},
    }
    profiles = {
        ("2023-09", "mh"): prof(bad=1000),
        ("2023-09", "tlc"): prof(rows=100, bad=50),
    }
    checks = evaluate(profiles, rules)
    assert levels(checks, "2023-09", "flag:bad_amount") == ["ok", "warn"]


def test_manifest_and_monthly_balance(monkeypatch):
    b = dc.b1
    manifest = dict(period="2023-08", rows_bronze=3, rows_silver=2, rows_quarantine=1)
    monkeypatch.setattr(b, "bronze_periods", lambda *_: {"2023-08": "file"})
    monkeypatch.setattr(b, "parquet_rows", lambda *_: 3)
    monkeypatch.setattr(b, "silver_counts", lambda *_: (2, 1))
    monkeypatch.setattr(b, "read_manifest", lambda *_: manifest)
    dc.reconcile_history(None, "2023-08", "2023-08", "run")
    manifest["rows_silver"] = 1
    with pytest.raises(RuntimeError, match="rows_silver"):
        dc.reconcile_history(None, "2023-08", "2023-08", "run")
    manifest.update(rows_silver=2, rows_bronze=4, rows_deferred=1, run_id="run")
    monkeypatch.setattr(b, "parquet_rows", lambda *_: 4)
    dc.reconcile_history(None, "2023-08", "2023-08", "run")
    with pytest.raises(RuntimeError, match="dòng chờ"):
        dc.reconcile_history(None, "2023-08", "2023-08", "other")
    manifest.clear()
    with pytest.raises(RuntimeError, match="manifest"):
        dc.reconcile_history(None, "2023-08", "2023-08", "run")


@pytest.mark.parametrize(
    ("missing", "wrong", "levels"), [(0, 1, ["ok", "warn"]), (1, 0, ["error", "ok"])]
)
def test_c5_levels(spark, missing, wrong, levels):
    df = spark.createDataFrame([(missing, wrong)], "missing long, wrong_final_version long")
    checks = dc.reconcile_crawl(df)
    assert [c["level"] for c in checks] == levels
    assert checks[1]["check"] == "c5.wrong_final_version"


def test_write_report_c5_warning_keeps_monthly_dates(tmp_path, monkeypatch):
    path = tmp_path / "report.parquet"
    es, bulk = Mock(), Mock()
    monkeypatch.setattr(dc, "object_store", fs.LocalFileSystem)
    monkeypatch.setattr(dc, "key", lambda *_: str(path))
    monkeypatch.setattr(dc.esu, "client", lambda: es)
    monkeypatch.setattr(helpers, "bulk", bulk)
    warning = dict(
        period="crawl",
        source="crawler",
        check="c5.wrong_final_version",
        value=1.0,
        warn=0.0,
        error=None,
        level="warn",
        note="",
    )
    month = dict(warning, period="2023-09", source="mh", check="flag:bad_duration")
    summary = dc.write_report([warning, month], "run", "2023-09-07")

    assert summary["status"] == "success"
    assert summary["warn"] == 2 and summary["error"] == 0
    bulk.assert_called_once()
    client, issues = bulk.call_args.args
    assert client is es
    crawl, monthly = issues
    assert "period" not in crawl
    assert crawl["_id"] == "run|crawl|crawler|c5.wrong_final_version"
    assert crawl["level"] == "warn" and crawl["value"] == 1
    assert monthly["period"] == "2023-09"
    assert pq.read_table(path)["period"].to_pylist() == ["crawl", "2023-09"]
