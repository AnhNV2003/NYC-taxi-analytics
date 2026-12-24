"""Kiểm thử B1 trên Parquet tạm, không kết nối Silo hay Kafka."""

from datetime import datetime
from unittest.mock import Mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyarrow import fs
from test_adapters import synthetic_records
from test_c5_reconcile import _curb

from taxi.jobs import b1_silver as b1
from taxi.jobs import bronze_to_silver as job
from taxi.jobs.c5_reconcile import trip_report
from taxi.schema import read_trip_file


@pytest.fixture
def bronze(tmp_path, monkeypatch):
    local = fs.LocalFileSystem()

    def key(*parts):
        return str(tmp_path.joinpath(*parts))

    for mod in (job, b1):
        monkeypatch.setattr(mod, "object_store", lambda: local)
        monkeypatch.setattr(mod, "key", key)
        monkeypatch.setattr(mod, "s3a", key)
    monkeypatch.setattr(
        b1,
        "read_trip_file",
        lambda spark, path, **kw: read_trip_file(spark, path.removeprefix("s3a://"), **kw),
    )
    (tmp_path / b1.MANIFEST).mkdir(parents=True)
    folder = tmp_path / b1.BRONZE_HISTORICAL / "year=2023" / "month=08"
    folder.mkdir(parents=True)
    pq.write_table(
        pa.table(
            {
                "tpep_pickup_datetime": [
                    datetime(2023, 8, 1, 7, 59),
                    datetime(2023, 8, 1, 8),
                    None,
                ],
                "tpep_dropoff_datetime": [datetime(2023, 8, 1, 8, 15)] * 3,
                "PULocationID": [161] * 3,
                "DOLocationID": [237] * 3,
            }
        ),
        folder / "yellow_tripdata_2023-08.parquet",
    )
    return tmp_path


def test_cutoff_and_manifest(spark, bronze):
    first = job.run(spark, "first", "2023-08-01T12:00:00Z")
    assert first == dict(rows_bronze=3, rows_silver=1, rows_quarantine=1, rows_deferred=1)
    later = job.run(spark, "later", "2023-09-01")
    assert later == dict(rows_bronze=3, rows_silver=2, rows_quarantine=1, rows_deferred=0)
    assert job.run(spark, "repeat", "2023-09-01") == later
    assert b1.read_manifest(job.object_store(), "2023-08")["run_id"] == "later"
    assert job.history_end("2023-11-01") == "2023-08"
    assert job.history_end("2023-08-01T03:59:00Z") == "2023-07"


def test_archive_matches_c5(spark, bronze):
    base = synthetic_records()[0]
    changed = base | {"version": 2, "status": "voided", "rec_key": "updated"}
    other = base | {"trip_uid": "202311-000000099", "rec_key": "other"}
    archive = bronze / job.BRONZE_CRAWL / "source=curb" / "ingest_date=2023-11-20"
    archive.mkdir(parents=True)
    pq.write_table(
        pa.table({"value": [_curb([base, other]), _curb([base, changed])]}), archive / "raw.parquet"
    )
    result = job.run(spark, "crawl", "2023-11-20T10:00:00-05:00")
    assert result["crawl_rows_latest"] == result["crawl_rows_silver"] == 2
    assert result["crawl_rows_quarantine"] == 0
    stored = spark.read.parquet(b1.partition_key(b1.SILVER_TRIPS, "2023-11"))
    expected = {base["trip_uid"]: (2, "voided"), other["trip_uid"]: (1, "active")}
    assert {r.trip_uid: (r.record_version, r.record_status) for r in stored.collect()} == expected
    hour = datetime(2023, 11, 20, 9)
    truth = spark.createDataFrame(
        [
            (uid, "curb", version, status, hour, hour, False)
            for uid, (version, status) in expected.items()
        ],
        "trip_uid string, source string, final_version int, final_status string, "
        "first_available_at timestamp, final_available_at timestamp, any_corrupt boolean",
    )
    parsed = job.parse_values(spark.read.parquet(str(archive))).cache()
    try:
        (row,) = trip_report(parsed, truth, datetime(2023, 11, 20, 10)).collect()
        assert row.duplicates == 1 and row.expected == row.crawled == 2
        assert row.missing == row.wrong_final_version == row.extra == 0
    finally:
        parsed.unpersist()


def test_airflow_forwards_cutoff(monkeypatch):
    from taxi.orchestration import batch

    run = Mock(return_value={"rows_silver": 3})
    client = Mock()
    monkeypatch.setattr(batch, "run_b1", run)
    monkeypatch.setattr(batch.esu, "client", lambda: client)
    batch.silver(None, "dag-run", "2023-11-01")
    run.assert_called_once_with(None, "dag-run", "2023-11-01")
    assert client.update.call_args.kwargs["doc"] == {"rows": {"rows_silver": 3}}
