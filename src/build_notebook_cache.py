from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession

from cli import SOURCE_FORMATS, add_minio_args, add_spark_args, spark_session_from_args
from trajectory_utils import load_trajectory_df, union_all_by_name


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build a reusable normalized trips_clean cache for notebooks."
    )
    add_minio_args(parser)
    add_spark_args(parser)
    parser.add_argument(
        "--prefixes",
        nargs="+",
        default=["2025"],
        help="Raw source prefixes to normalize",
    )
    parser.add_argument(
        "--cache-prefix",
        default="notebook_cache/trips_clean_2025",
        help="Destination prefix for the normalized cache",
    )
    parser.add_argument(
        "--source-format",
        default="parquet",
        choices=SOURCE_FORMATS,
        help="Input source format",
    )
    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Overwrite an existing notebook cache",
    )
    return parser.parse_args()


def s3_path_exists(spark: SparkSession, path_str: str) -> bool:
    path = spark._jvm.org.apache.hadoop.fs.Path(path_str)
    filesystem = path.getFileSystem(spark._jsc.hadoopConfiguration())
    return filesystem.exists(path)


def main() -> None:
    args = parse_args()

    spark = spark_session_from_args(args, app_name="build-notebook-cache")

    cache_path = f"s3a://{args.bucket}/{args.cache_prefix.strip('/')}"

    if s3_path_exists(spark, cache_path) and not args.refresh:
        print(f"Notebook cache already exists: {cache_path}")
        spark.stop()
        return

    yearly_dfs: list[DataFrame] = []
    for prefix in args.prefixes:
        source_path = f"s3a://{args.bucket}/{prefix.strip('/')}"
        print(f"Normalizing raw trajectory data from: {source_path}")
        yearly_dfs.append(
            load_trajectory_df(
                spark,
                args.source_format,
                source_path,
                layout="raw",
                merge_schema=True,
            )
        )

    trajectory_df = union_all_by_name(yearly_dfs).repartition("trip_year", "trip_month")

    print(f"Writing normalized notebook cache to: {cache_path}")
    (
        trajectory_df.write.mode("overwrite")
        .partitionBy("trip_year", "trip_month")
        .parquet(cache_path)
    )

    print(f"Notebook cache ready: {cache_path}")
    spark.stop()


if __name__ == "__main__":
    main()
