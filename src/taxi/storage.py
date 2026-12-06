"""Bố cục dữ liệu trên object store (DC5) và client S3 dùng pyarrow (không cần Spark)."""

from __future__ import annotations

from urllib.parse import urlparse

from pyarrow import fs

from project_config import (
    DEFAULT_MINIO_ACCESS_KEY,
    DEFAULT_MINIO_BUCKET,
    DEFAULT_MINIO_ENDPOINT,
    DEFAULT_MINIO_SECRET_KEY,
)

BUCKET = DEFAULT_MINIO_BUCKET

# Tầng dữ liệu (prefix trong bucket)
BRONZE_HISTORICAL = "bronze/historical"
BRONZE_CRAWL = "bronze/crawl"
SILVER_TRIPS = "silver/trips_clean"
SILVER_QUARANTINE = "silver/trips_quarantine"
GOLD = "gold"
ML = "ml"
MODELS = "models"
CHECKPOINTS = "checkpoints"
STATE = "state"
REFERENCE = "reference"  # dữ liệu ngoài: thời tiết, ngày lễ, zone (X1, X2)


def s3a(*parts: str) -> str:
    """Đường dẫn cho Spark, ví dụ s3a("silver/trips_clean") -> s3a://taxi-data/silver/trips_clean."""
    return "s3a://" + "/".join([BUCKET, *[p.strip("/") for p in parts]])


def key(*parts: str) -> str:
    """Đường dẫn cho pyarrow S3FileSystem: bucket/prefix/..."""
    return "/".join([BUCKET, *[p.strip("/") for p in parts]])


def object_store() -> fs.S3FileSystem:
    url = urlparse(DEFAULT_MINIO_ENDPOINT)
    return fs.S3FileSystem(
        access_key=DEFAULT_MINIO_ACCESS_KEY,
        secret_key=DEFAULT_MINIO_SECRET_KEY,
        endpoint_override=url.netloc,
        scheme=url.scheme or "http",
        region="us-east-1",
        allow_bucket_creation=False,
    )


def historical_key(period: str) -> str:
    """bronze/historical/year=YYYY/month=MM/yellow_tripdata_YYYY-MM.parquet"""
    year, month = period.split("-")
    return key(
        BRONZE_HISTORICAL, f"year={year}", f"month={month}", f"yellow_tripdata_{period}.parquet"
    )
