"""DC3: bản trùng, cặp huỷ, điều chỉnh âm và phiên bản crawl."""

from datetime import datetime

from pyspark.sql import functions as F
from test_cleaning import RULES, trip

from taxi.dedupe import latest_version
from taxi.jobs.b1_silver import prepare
from taxi.schema import BASE_SCHEMA


def historical(spark, rows):
    df = spark.createDataFrame(rows, BASE_SCHEMA).withColumn(
        "dq_flags", F.array(F.lit("dst_overlap"))
    )
    out = prepare(df, RULES).collect()
    assert len(out) == len(rows)
    assert all("dst_overlap" in row.dq_flags for row in out)
    return {row.trip_uid: row for row in out}


def test_duplicate_key_and_validity(spark):
    rows = [
        trip("b"),
        trip("a"),
        trip("c", payment_type=2),
        trip("distance", trip_distance=2.1),
        trip("total", total_amount=21.0),
        trip("vendor", vendor_id=1),
        trip("pu", pu_location_id=162),
        trip("do", do_location_id=238),
        trip("time", minutes=13),
        trip("fare", fare_amount=12.0, total_amount=trip("a")["total_amount"]),
    ]
    out = historical(spark, rows)
    assert {k for k, r in out.items() if "duplicate" in r.dq_flags} == {"b", "c"}
    assert out["a"].is_valid_demand
    for key in ("b", "c"):
        assert all(not out[key]["is_valid_" + purpose] for purpose in RULES.purposes)


def test_void_one_to_one_after_duplicates(spark):
    rows = [
        trip("p", fare_amount=10.0, total_amount=14.0),
        trip("p_copy", fare_amount=10.0, total_amount=14.0),
        trip("n", fare_amount=-10.0, total_amount=-14.0),
        trip("n_copy", fare_amount=-10.0, total_amount=-14.0),
        trip("n_extra", fare_amount=-10.0, total_amount=-15.0),
    ]
    out = historical(spark, list(reversed(rows)))
    assert {k for k, r in out.items() if r.record_status == "voided"} == {"p", "n"}
    assert {k for k, r in out.items() if "duplicate" in r.dq_flags} == {"p_copy", "n_copy"}
    assert {k for k, r in out.items() if "negative_amount" in r.dq_flags} == {"n_extra"}
    for key in ("p", "n"):
        assert not out[key].is_valid_demand and not out[key].is_valid_fare
    refund = out["n_extra"]
    assert refund.record_status == "active" and refund.total_amount == -15.0
    assert refund.is_valid_demand and not refund.is_valid_fare


def test_wrong_trip_or_amount_never_voided(spark):
    rows = [
        trip("p", fare_amount=10.0),
        trip("different", fare_amount=-9.99),
        trip("other", fare_amount=-10.0, do_location_id=238),
        trip("zero", fare_amount=0.0),
        trip("missing", fare_amount=None),
    ]
    out = historical(spark, rows)
    assert all(r.record_status == "active" for r in out.values())
    assert {k for k, r in out.items() if "negative_amount" in r.dq_flags} == {"different", "other"}


def test_crawl_version_before_update_time(spark):
    early = datetime(2023, 9, 1)
    late = datetime(2023, 9, 2)
    rows = [
        trip("a", record_version=1, updated_at=late),
        trip("a", record_version=2, updated_at=early, record_status="voided"),
        trip("b", record_version=2, updated_at=None),
        trip("b", record_version=2, updated_at=early),
        trip("b", record_version=2, updated_at=late, fare_amount=17.0),
    ]
    out = (
        prepare(spark.createDataFrame(rows, BASE_SCHEMA), RULES, dedupe=latest_version)
        .orderBy("trip_uid")
        .collect()
    )
    a, b = out
    assert a.record_version == 2 and a.record_status == "voided" and not a.is_valid_demand
    assert b.trip_uid == "b" and b.fare_amount == 17.0


def test_eda_requires_complete_dataset_and_both_targets():
    from pathlib import Path
    from runpy import run_path

    import pytest

    audit = run_path(str(Path(__file__).resolve().parents[1] / "scripts" / "verify_dc3.py"))
    verify = audit["verify"]
    months = audit["MONTHS"]
    totals = dict(rows=689093408, negative=4967499, pairs=2497015, duplicates=124491)
    assert "chưa kết luận" in verify(totals, months - {"2026-09"})
    assert "chưa kết luận" in verify(dict(totals, rows=1000), months)
    assert "đạt" in verify(dict(totals, duplicates=125735, pairs=2472045), months)
    for key, value in (("duplicates", 125736), ("pairs", 2472044)):
        with pytest.raises(ValueError, match=key):
            verify({**totals, key: value}, months)
