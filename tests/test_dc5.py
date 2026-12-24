"""DC5: kiểm tra trực tiếp file Silver bằng Spark và PyArrow trên ổ tạm."""

from datetime import datetime
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from pyarrow import fs
from pyspark.sql import functions as F
from test_b1_silver import RULES, frame
from test_cleaning import trip

from taxi.jobs import b1_silver as b1


@pytest.fixture
def store(tmp_path, monkeypatch):
    def local(*parts):
        return str(tmp_path.joinpath(*parts))

    monkeypatch.setattr(b1, "key", local)
    monkeypatch.setattr(b1, "s3a", local)
    return fs.LocalFileSystem()


def read_month(prefix, period):
    folder = Path(b1.partition_key(prefix, period))
    rows = []
    for path in folder.glob("*.parquet"):
        pf = pq.ParquetFile(path)
        for i in range(pf.metadata.num_row_groups):
            group = pf.metadata.row_group(i)
            assert all(group.column(j).compression == "ZSTD" for j in range(group.num_columns))
        part = pf.read().to_pylist()
        assert part == sorted(part, key=lambda r: r["pickup_datetime"])
        rows.extend(part)
    return sorted(rows, key=lambda r: r["trip_uid"])


def test_repeat_and_lineage(spark, store):
    source = "yellow_tripdata_2023-09.parquet"
    raw = frame(
        spark,
        [
            trip("late", pickup=datetime(2023, 9, 2), source_row=0, source_file=source),
            trip("early", source_row=1, source_file=source),
            trip("bad", pickup=datetime(2001, 1, 1), source_row=2, source_file=source),
        ],
    )
    period = "2023-09"
    snapshots = []
    for run in ("one", "two"):
        full = b1.with_period(b1.prepare(raw, RULES), period, run).cache()
        try:
            assert b1.write_silver(full, store, {period: 3}) == (2, 1)
        finally:
            full.unpersist()
        clean = read_month(b1.SILVER_TRIPS, period)
        rejected = read_month(b1.SILVER_QUARANTINE, period)
        assert rejected[0]["reject_reason"] == "pickup_out_of_range"
        rows = clean + rejected
        assert {r["trip_uid"]: r["source_row"] for r in rows} == {"late": 0, "early": 1, "bad": 2}
        for row in rows:
            assert row["source_file"] == source and row["dq_rule_version"] == RULES.version
            assert row.pop("batch_run_id") == run
        snapshots.append(rows)
    assert snapshots[0] == snapshots[1]


def test_overwrite_empty_side_and_keep_other_month(spark, store):
    # Buộc cấu hình phiên là static để kiểm tra chính writer bật dynamic.
    session = spark.newSession()
    session.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
    base = frame(session, [trip("x")]).withColumn("quarantine_reason", F.lit(None).cast("string"))
    aug = b1.with_period(base, "2023-08", "keep")
    sep = b1.with_period(base, "2023-09", "replace")
    b1.write_silver(aug.unionByName(sep), store, {"2023-08": 1, "2023-09": 1})
    bad = sep.withColumn("quarantine_reason", F.lit("missing_required"))
    assert b1.write_silver(bad, store, {"2023-09": 1}) == (0, 1)
    assert b1.write_silver(sep, store, {"2023-09": 1}) == (1, 0)
    with pytest.raises(RuntimeError, match="bronze"):
        b1.write_silver(bad, store, {"2023-09": 2})
    assert b1.silver_counts(store, "2023-09") == (1, 0)
    assert read_month(b1.SILVER_TRIPS, "2023-08")[0]["batch_run_id"] == "keep"


def test_duplicate_bronze_month_rejected(store):
    root = Path(b1.key(b1.BRONZE_HISTORICAL))
    for name in ("a", "b"):
        folder = root / name
        folder.mkdir(parents=True)
        (folder / "yellow_tripdata_2023-08.parquet").touch()
    with pytest.raises(ValueError, match="2023-08"):
        b1.bronze_periods(store, "2023-08", "2023-08")
