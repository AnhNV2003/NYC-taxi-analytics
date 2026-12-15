"""E1: profiling từng cột × tháng và tần suất mã, đọc trực tiếp từng file TLC."""

from __future__ import annotations

import argparse
from pathlib import Path

from elasticsearch import helpers
from pyspark.sql import functions as F
from pyspark.sql.types import NumericType

from project_config import DATASET_DIR
from spark_session import build_spark_session
from taxi import es as esu
from taxi.jobs.b1_silver import bronze_periods
from taxi.schema import period_of, read_trip_file
from taxi.storage import GOLD, object_store, s3a

QUANTILES = (0.001, 0.01, 0.25, 0.5, 0.75, 0.99, 0.999)
CODES = ("vendor_id", "payment_type", "ratecode_id", "store_and_fwd_flag", "request_source")


def profile(spark, path):
    period = period_of(path)
    raw = spark.read.parquet(path)
    stats = [F.count("*").alias("n")]
    for field in raw.schema.fields:
        col = F.col(field.name)
        name = field.name
        stats.extend(
            [
                F.count_if(col.isNull()).alias(f"{name}_null"),
                F.approx_count_distinct(col).alias(f"{name}_unique"),
            ]
        )
        if isinstance(field.dataType, NumericType):
            stats.extend(
                [
                    F.count_if(col == 0).alias(f"{name}_zero"),
                    F.count_if(col < 0).alias(f"{name}_negative"),
                    F.min(col).cast("double").alias(f"{name}_min"),
                    F.max(col).cast("double").alias(f"{name}_max"),
                    F.percentile_approx(col.cast("double"), list(QUANTILES), 5000).alias(
                        f"{name}_percentiles"
                    ),
                ]
            )
    result = raw.agg(*stats).first().asDict()
    rows = []
    for field in raw.schema.fields:
        name = field.name
        rows.append(
            {
                "month": period + "-01",
                "column": name,
                "data_type": field.dataType.simpleString(),
                "rows": result["n"],
                "null_count": result[f"{name}_null"],
                "null_rate": result[f"{name}_null"] / result["n"] if result["n"] else None,
                "approx_distinct": result[f"{name}_unique"],
                **{
                    k: result.get(f"{name}_{k}")
                    for k in ("zero", "negative", "min", "max", "percentiles")
                },
            }
        )
    return rows


def code_frequencies(df, period):
    counts = df.select(
        F.explode(
            F.array(
                *[
                    F.struct(F.lit(name).alias("column"), F.col(name).cast("string").alias("code"))
                    for name in CODES
                ]
            )
        ).alias("codes")
    ).select("codes.*")
    return counts.groupBy("column", "code").count().withColumn("month", F.lit(period))


def trip_files(start, end):
    """Tháng -> đường dẫn file TLC: bronze trên Silo trước, thiếu thì lấy file local."""
    paths = {
        period: f"s3a://{p}" for period, p in bronze_periods(object_store(), start, end).items()
    }
    for path in sorted(Path(DATASET_DIR).glob("parquet/*/*/yellow_tripdata_*.parquet")):
        period = period_of(str(path))
        if start <= period <= end:
            paths.setdefault(period, str(path))
    if not paths:
        raise RuntimeError("Không có file trong khoảng EDA")
    return paths


def run(spark, start, end, include_codes, publish):
    paths = trip_files(start, end)
    client = esu.client() if publish else None
    for period, path in sorted(paths.items()):
        rows = profile(spark, path)
        schema = (
            "month string, column string, data_type string, rows long, null_count long, "
            "null_rate double, approx_distinct long, zero long, negative long, "
            "min double, max double, percentiles array<double>"
        )
        output = s3a(GOLD, "eda")
        spark.createDataFrame(rows, schema).write.mode("overwrite").parquet(
            f"{output}/column_profile/period={period}"
        )
        if client:
            helpers.bulk(
                client,
                (
                    {"_index": "eda-column-profile", "_id": f"{period}:{r['column']}", "_source": r}
                    for r in rows
                ),
            )
        if include_codes:
            frame = read_trip_file(spark, path)
            code_frequencies(frame, period).write.mode("overwrite").parquet(
                f"{output}/codes/period={period}"
            )
        print(f"{period}: {rows[0]['rows']:,} dòng, {len(rows)} cột", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", default="2023-06")
    parser.add_argument("--end", default="2023-08")
    parser.add_argument("--profile-only", action="store_true")
    parser.add_argument("--publish", action="store_true")
    args = parser.parse_args()
    spark = build_spark_session("taxi-eda")
    try:
        run(spark, args.start, args.end, not args.profile_only, args.publish)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
