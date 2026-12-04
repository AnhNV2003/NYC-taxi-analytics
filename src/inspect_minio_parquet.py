"""Read parquet from MinIO with Spark and print schema, samples and null counts."""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, count

from cli import add_minio_args, add_spark_args, spark_session_from_args


def describe_dataframe(df: DataFrame, sample_rows: int) -> None:
    print("\n=== Schema ===")
    df.printSchema()

    print(f"\n=== Sample rows ({sample_rows}) ===")
    df.show(sample_rows, truncate=False)

    non_null_counts = (
        df.agg(count("*").alias("__total_rows__"), *[count(col(c)).alias(c) for c in df.columns])
        .collect()[0]
        .asDict()
    )
    total_rows = non_null_counts.pop("__total_rows__")

    print("\n=== Row count ===")
    print(total_rows)

    print("\n=== Column count ===")
    print(len(df.columns))

    print("\n=== Null counts ===")
    for column_name in df.columns:
        print(f"{column_name}: {total_rows - non_null_counts[column_name]}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    add_minio_args(parser)
    add_spark_args(parser)
    parser.add_argument(
        "--prefix",
        default="",
        help="Object prefix inside the bucket. Use trailing slash for a folder-like prefix.",
    )
    parser.add_argument("--sample-rows", type=int, default=5, help="Number of sample rows to print")
    args = parser.parse_args()

    spark = spark_session_from_args(args, app_name="inspect-minio-parquet")

    path = f"s3a://{args.bucket}/{args.prefix}"
    print(f"Reading parquet from: {path}")

    df = spark.read.option("recursiveFileLookup", "true").parquet(path)
    describe_dataframe(df, args.sample_rows)

    spark.stop()


if __name__ == "__main__":
    main()
