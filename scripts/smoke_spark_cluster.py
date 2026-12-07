"""Smoke Spark Standalone trên job có thời gian quan sát và dữ liệu Silo chỉ đọc."""

from __future__ import annotations

import argparse
import hashlib
import json
import socket
import time

from spark_session import build_spark_session

PARTITIONS = 72
VALUES = range(PARTITIONS)


def workload(partition):
    host = socket.gethostname()
    time.sleep(2)
    yield (host, sum(partition))


def report(**event) -> None:
    print(json.dumps(event, sort_keys=True), flush=True)


def lifecycle(stage: str) -> None:
    spark = build_spark_session(
        f"nyc-taxi-smoke-{stage}",
        packages="",
        extra_configs={
            "spark.cores.max": "6",
            "spark.executor.cores": "2",
            "spark.executor.memory": "1g",
        },
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        app = spark.sparkContext.applicationId
        report(event="started", app=app, stage=stage)
        parts = spark.sparkContext.parallelize(VALUES, PARTITIONS).mapPartitions(workload).collect()
        if len(parts) != PARTITIONS or sum(value for _, value in parts) != sum(VALUES):
            raise RuntimeError("Sai kiểm đếm hoặc checksum sau khi worker thay đổi.")
        report(
            event="completed",
            app=app,
            stage=stage,
            count=len(parts),
            checksum=sum(value for _, value in parts),
            workers=sorted({host for host, _ in parts}),
        )
    finally:
        spark.stop()


def parquet(month: str) -> None:
    import pyarrow.parquet as pq

    from taxi.schema import read_trip_file
    from taxi.storage import historical_key, object_store

    path = historical_key(month)
    with object_store().open_input_file(path) as handle:
        expected = pq.ParquetFile(handle).metadata.num_rows
    spark = build_spark_session(
        f"nyc-taxi-silo-smoke-{month}",
        extra_configs={
            "spark.cores.max": "6",
            "spark.executor.cores": "2",
            "spark.executor.memory": "2g",
            "spark.sql.shuffle.partitions": "24",
        },
    )
    try:
        from pyspark.sql import functions as f

        spark.sparkContext.setLogLevel("WARN")
        start = time.monotonic()
        rows = (
            read_trip_file(spark, "s3a://" + path, "historical")
            .groupBy("pu_location_id")
            .agg(f.count("*").alias("trips"))
            .orderBy(f.col("pu_location_id").asc_nulls_first())
            .collect()
        )
        count = sum(row["trips"] for row in rows)
        if count != expected:
            raise RuntimeError(f"Spark đếm {count} dòng, footer Parquet ghi {expected}.")
        summary = json.dumps([list(row) for row in rows]).encode()
        report(
            event="parquet",
            app=spark.sparkContext.applicationId,
            month=month,
            rows=count,
            groups=len(rows),
            checksum=hashlib.sha256(summary).hexdigest(),
            duration_s=round(time.monotonic() - start, 2),
        )
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--stage", choices=("join", "drain", "loss"))
    modes.add_argument("--month")
    args = parser.parse_args()
    if args.stage:
        lifecycle(args.stage)
    else:
        parquet(args.month)


if __name__ == "__main__":
    main()
