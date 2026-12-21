"""DC6: kiểm tra ngưỡng và chặn luồng công bố khi file Silver bị sửa."""

from unittest.mock import Mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyarrow import fs

from taxi.jobs import b1_silver as b1
from taxi.jobs import dq_gates as dq
from taxi.orchestration import batch


def test_psi_e6_and_limits():
    assert dq.psi([0, 10, 20], [0, 10, 20]) == 0
    assert dq.psi([0, 100], [100, 0]) > 0.2
    with pytest.raises(ValueError):
        dq.psi([0, 0], [1, 0])
    assert dq.check("p", "psi", 0.2, 0.2, "warn", strict=True)["status"] == "warn"
    assert dq.check("p", "rate", 0.3, 0.3, "warn")["status"] == "success"
    cfg = dq.expectations()
    assert all(sum(spec["counts"]) == 9038551 for spec in cfg["baseline"].values())


def test_corrupted_silver_blocks_publish(spark, tmp_path, monkeypatch):
    def local(*parts):
        return str(tmp_path.joinpath(*parts))

    store = fs.LocalFileSystem()
    monkeypatch.setattr(b1, "key", local)
    monkeypatch.setattr(dq, "object_store", lambda: store)
    monkeypatch.setattr(dq, "s3a", local)
    es = Mock()
    monkeypatch.setattr(batch.esu, "client", lambda: es)
    source = tmp_path / b1.BRONZE_HISTORICAL
    source.mkdir(parents=True)
    pq.write_table(pa.table({"id": [1, 2]}), source / "yellow_tripdata_2023-08.parquet")
    (tmp_path / b1.MANIFEST).mkdir(parents=True)
    b1.write_manifest(store, "2023-08", dict(rows_bronze=2, rows_silver=2, rows_quarantine=0))
    folder = tmp_path / b1.SILVER_TRIPS / "year=2023" / "month=8"
    folder.mkdir(parents=True)
    path = folder / "part.parquet"
    cfg = dq.expectations()
    fields = {name: [1, 2] for name in cfg["required"]}
    fields.update(
        trip_uid=["a", "b"],
        dq_flags=[["missing_meter_data"], []],
        trip_distance=[1.0, 2.0],
        fare_amount=[10.0, 11.0],
        total_amount=[14.0, 15.0],
    )
    valid = pa.table(fields)
    pq.write_table(valid, path)
    cutoff = "2023-09-01"
    dc6 = Mock()
    monkeypatch.setattr(batch.dc6_gates, "run", dc6)
    batch.gates(spark, "warn", cutoff)
    dc6.assert_called_once_with(spark, "warn", cutoff)
    doc = es.index.call_args.kwargs["document"]
    assert doc["status"] == "warn"
    assert any(
        x["metric"] == "flag.missing_meter_data" and x["value"] == 0.5 for x in doc["issues"]
    )
    for run, data, metric in [
        ("missing", valid.slice(0, 1), "balance"),
        ("null", pa.table(fields | {"trip_uid": ["a", None]}), "null.trip_uid"),
    ]:
        pq.write_table(data, path)
        with pytest.raises(RuntimeError, match="DC6"):
            batch.gates(spark, run, cutoff)
        call = es.index.call_args.kwargs
        assert call["index"] == "dq-checks" and call["id"] == f"tv1-{run}"
        assert call["document"]["status"] == "error"
        assert any(
            r["metric"] == metric and r["status"] == "error" for r in call["document"]["issues"]
        )
        es.indices.update_aliases.assert_not_called()
    report = spark.read.parquet(local("gold", "tv1_dq_report"))
    assert {
        r.run_id for r in report.where("status='error'").select("run_id").distinct().collect()
    } == {"missing", "null"}


def test_crawl_balance_uses_latest_and_current_run(spark, tmp_path, monkeypatch):
    def local(*parts):
        return str(tmp_path.joinpath(*parts))

    monkeypatch.setattr(dq, "key", local)
    monkeypatch.setattr(dq, "s3a", local)
    silver = spark.createDataFrame(
        [("r", 2023, 8), ("r", 2023, 9), ("old", 2023, 9)],
        "batch_run_id string, year int, month int",
    )
    silver.where("month=9").write.parquet(local(dq.SILVER_QUARANTINE))
    totals = {"crawl_rows_latest": 2, "crawl_rows_silver": 1, "crawl_rows_quarantine": 1}
    checks = list(dq.crawl_balance(spark, fs.LocalFileSystem(), silver, "r", totals))
    assert [r["status"] for r in checks] == ["success"] * 3
    totals["crawl_rows_latest"] = 3
    checks = list(dq.crawl_balance(spark, fs.LocalFileSystem(), silver, "r", totals))
    assert checks[-1]["status"] == "error"


def test_config_rejects_missing_flag(tmp_path):
    import yaml

    cfg = dq.expectations()
    del cfg["flag_max"]["duplicate"]
    path = tmp_path / "bad.yaml"
    path.write_text(yaml.safe_dump(cfg), encoding="utf8")
    with pytest.raises(ValueError, match="rulebook"):
        dq.expectations(path)


def test_unreadable_parquet_stops_gate(spark, tmp_path, monkeypatch):
    store = fs.LocalFileSystem()

    def local(*parts):
        return str(tmp_path.joinpath(*parts))

    monkeypatch.setattr(b1, "key", local)
    monkeypatch.setattr(dq, "object_store", lambda: store)
    monkeypatch.setattr(dq, "s3a", local)
    (tmp_path / b1.MANIFEST).mkdir(parents=True)
    b1.write_manifest(store, "2023-08", dict(rows_bronze=1, rows_silver=1, rows_quarantine=0))
    folder = tmp_path / b1.BRONZE_HISTORICAL
    folder.mkdir(parents=True)
    (folder / "yellow_tripdata_2023-08.parquet").write_bytes(b"corrupt")
    es = Mock()
    with pytest.raises(pa.ArrowInvalid):
        dq.run(spark, "broken", "2023-09-01", es)
    assert es.index.call_args.kwargs["document"]["status"] == "error"
    assert spark.read.parquet(local("gold", "tv1_dq_report")).first().metric == "execution_error"
