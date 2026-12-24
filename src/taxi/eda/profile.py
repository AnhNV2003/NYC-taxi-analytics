"""E1–E3: xem schema, phân phối và tương quan từ từng file TLC."""

from __future__ import annotations

import argparse
from itertools import batched
from pathlib import Path

from elasticsearch import helpers
from pyspark.sql import functions as F
from pyspark.sql.types import NullType, NumericType

from install_dataset import format_year_month, month_range, parse_year_month
from project_config import DATASET_DIR
from spark_session import build_spark_session
from taxi import es as esu
from taxi.eda.distributions import write_month
from taxi.jobs.b1_silver import bronze_periods
from taxi.schema import add_derived, period_of, read_trip_file
from taxi.storage import GOLD, object_store, s3a

QUANTILES = (0.001, 0.01, 0.25, 0.5, 0.75, 0.99, 0.999)
CODES = ("vendor_id", "payment_type", "ratecode_id", "store_and_fwd_flag", "request_source")
PAIRS = (
    ("fare_amount", "trip_distance"),
    ("fare_amount", "trip_duration_min"),
    ("tip_amount", "fare_amount"),
    ("total_amount", "fare_amount"),
)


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
        elif not isinstance(field.dataType, NullType):
            stats.extend(
                [
                    F.min(col).cast("string").alias(f"{name}_min_text"),
                    F.max(col).cast("string").alias(f"{name}_max_text"),
                ]
            )
    result = raw.agg(*stats).first().asDict()
    # Đếm theo nhóm nhỏ để giới hạn số dòng Spark sinh ra khi đếm phân biệt nhiều cột.
    distinct = {}
    for names in batched(raw.columns, 4):
        counts = raw.agg(*(F.count_distinct(c).alias(c) for c in names)).first()
        distinct.update(counts.asDict())
    n = result["n"]
    rows = []
    for field in raw.schema.fields:
        name = field.name
        rows.append(
            {
                "month": period + "-01",
                "column": name,
                "data_type": field.dataType.simpleString(),
                "rows": n,
                "null_count": result[f"{name}_null"],
                "null_rate": result[f"{name}_null"] / n if n else None,
                "zero_rate": result[f"{name}_zero"] / n if n and f"{name}_zero" in result else None,
                "negative_rate": (
                    result[f"{name}_negative"] / n if n and f"{name}_negative" in result else None
                ),
                "distinct_count": distinct[name],
                "approx_distinct": result[f"{name}_unique"],
                **{
                    k: result.get(f"{name}_{k}")
                    for k in (
                        "zero",
                        "negative",
                        "min",
                        "max",
                        "min_text",
                        "max_text",
                        "percentiles",
                    )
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


def correlations_by_month(df, period):
    work = df.where(
        F.col("fare_amount").between(0, 1000) & F.col("trip_distance").between(0.1, 100)
    )
    pearson = work.agg(*[F.corr(a, b).alias(f"{a}__{b}") for a, b in PAIRS]).first().asDict()
    correlations = [
        {"month": period, "left": a, "right": b, "pearson": pearson[f"{a}__{b}"]} for a, b in PAIRS
    ]
    return correlations


def trip_files(start, end):
    """Tháng -> đường dẫn file TLC: bronze trên Silo trước, thiếu thì lấy file local."""
    paths = {
        period: f"s3a://{p}" for period, p in bronze_periods(object_store(), start, end).items()
    }
    for path in sorted(Path(DATASET_DIR).glob("*/*/yellow_tripdata_*.parquet")):
        period = period_of(str(path))
        if start <= period <= end:
            paths.setdefault(period, str(path))
    if not paths:
        raise RuntimeError("Không có file trong khoảng EDA")
    return paths


def input_paths(start, end, *, local=False):
    """Ưu tiên Bronze, dùng file cục bộ cho những tháng chưa nạp lên Silo."""
    periods = month_range(parse_year_month(start), parse_year_month(end))
    if not periods:
        raise ValueError("Tháng đầu phải trước hoặc bằng tháng cuối")
    bronze = {} if local else bronze_periods(object_store(), start, end)
    paths = {period: f"s3a://{p}" for period, p in bronze.items()}
    for path in sorted(Path(DATASET_DIR).glob("*/*/yellow_tripdata_*.parquet")):
        period = period_of(str(path))
        if start <= period <= end:
            paths.setdefault(period, str(path))
    missing = [format_year_month(p) for p in periods if format_year_month(p) not in paths]
    if missing:
        raise FileNotFoundError(f"Thiếu dữ liệu EDA cho tháng {', '.join(missing)}")
    return paths


def run(
    spark, start, end, include_histograms, publish, *, paths=None, output=None, include_codes=True
):
    paths = input_paths(start, end) if paths is None else paths
    output = output or s3a(GOLD, "eda")
    client = esu.client() if publish else None
    for period, path in sorted(paths.items()):
        rows = profile(spark, path)
        schema = (
            "month string, column string, data_type string, rows long, null_count long, "
            "null_rate double, approx_distinct long, zero long, negative long, "
            "min double, max double, percentiles array<double>, distinct_count long, "
            "zero_rate double, negative_rate double, min_text string, max_text string"
        )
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
        if not include_codes:
            continue
        trips = read_trip_file(spark, path)
        code_frequencies(trips, period).write.mode("overwrite").parquet(
            f"{output}/codes/period={period}"
        )
        if include_histograms:
            frame = add_derived(trips)
            write_month(frame, period, output)
            correlations = correlations_by_month(frame, period)
            spark.createDataFrame(
                correlations, "month string, left string, right string, pearson double"
            ).write.mode("overwrite").parquet(f"{output}/correlations/period={period}")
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
        run(
            spark,
            args.start,
            args.end,
            False,
            args.publish,
            paths=trip_files(args.start, args.end),
            include_codes=not args.profile_only,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
