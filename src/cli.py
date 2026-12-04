"""Shared command-line options for scripts that talk to MinIO and the Spark cluster."""

from __future__ import annotations

import argparse
from typing import TYPE_CHECKING

from project_config import (
    DEFAULT_MINIO_ACCESS_KEY,
    DEFAULT_MINIO_BUCKET,
    DEFAULT_MINIO_ENDPOINT,
    DEFAULT_MINIO_SECRET_KEY,
    DEFAULT_SPARK_DRIVER_HOST,
    DEFAULT_SPARK_MASTER,
)

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

SOURCE_FORMATS = ["parquet", "orc", "avro"]


def add_minio_args(parser: argparse.ArgumentParser, *, with_bucket: bool = True) -> None:
    if with_bucket:
        parser.add_argument("--bucket", default=DEFAULT_MINIO_BUCKET, help="MinIO bucket name")
    parser.add_argument(
        "--endpoint",
        default=DEFAULT_MINIO_ENDPOINT,
        help="MinIO S3 endpoint visible from Spark",
    )
    parser.add_argument("--access-key", default=DEFAULT_MINIO_ACCESS_KEY, help="MinIO access key")
    parser.add_argument("--secret-key", default=DEFAULT_MINIO_SECRET_KEY, help="MinIO secret key")


def add_spark_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--master", default=DEFAULT_SPARK_MASTER, help="Spark master URL")
    parser.add_argument(
        "--driver-host",
        default=DEFAULT_SPARK_DRIVER_HOST,
        help="Driver host/IP reachable from Spark workers",
    )


def spark_session_from_args(args: argparse.Namespace, app_name: str) -> SparkSession:
    from spark_session import build_spark_session  # lazy: keeps pyspark optional

    spark = build_spark_session(
        app_name=app_name,
        endpoint=args.endpoint,
        access_key=args.access_key,
        secret_key=args.secret_key,
        master=args.master,
        driver_host=args.driver_host,
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
