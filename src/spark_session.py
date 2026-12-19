from __future__ import annotations

import os
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession

from project_config import (
    DEFAULT_MINIO_ACCESS_KEY,
    DEFAULT_MINIO_ENDPOINT,
    DEFAULT_MINIO_SECRET_KEY,
    DEFAULT_SPARK_DRIVER_BIND_ADDRESS,
    DEFAULT_SPARK_DRIVER_HOST,
    DEFAULT_SPARK_DRIVER_MEMORY,
    DEFAULT_SPARK_IVY_DIR,
    DEFAULT_SPARK_MASTER,
    DEFAULT_SPARK_PACKAGES,
)


def build_spark_session(
    app_name: str,
    endpoint: str = DEFAULT_MINIO_ENDPOINT,
    access_key: str = DEFAULT_MINIO_ACCESS_KEY,
    secret_key: str = DEFAULT_MINIO_SECRET_KEY,
    *,
    master: str | None = None,
    driver_host: str | None = DEFAULT_SPARK_DRIVER_HOST,
    packages: str | None = DEFAULT_SPARK_PACKAGES,
    extra_configs: dict[str, str] | None = None,
) -> SparkSession:
    """Tạo SparkSession đọc/ghi object store qua S3A; master lấy từ `SPARK_MASTER`."""
    # Worker phải dùng cùng Python với driver, nếu không Spark báo lệch phiên bản.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    # Worker Python cần thấy package của project (taxi, ...) giống driver.
    src = str(Path(__file__).resolve().parent)
    paths = os.environ.get("PYTHONPATH", "").split(os.pathsep)
    if src not in paths:
        os.environ["PYTHONPATH"] = os.pathsep.join([src, *filter(None, paths)])
    # Python đổi datetime không múi giờ theo TZ của process: ép về giờ New York như dữ liệu.
    os.environ["TZ"] = "America/New_York"
    time.tzset()
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.driver.bindAddress", DEFAULT_SPARK_DRIVER_BIND_ADDRESS)
        .config("spark.driver.memory", DEFAULT_SPARK_DRIVER_MEMORY)
        .config("spark.sql.session.timeZone", "America/New_York")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=America/New_York")
        .config("spark.executor.extraJavaOptions", "-Duser.timezone=America/New_York")
        .config("spark.jars.ivy", DEFAULT_SPARK_IVY_DIR)
        .config("spark.shuffle.readHostLocalDisk", "false")
        # Parquet ghi timestamp INT64 micros (isAdjustedToUTC) thay INT96: pyarrow đọc đúng múi giờ
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        # mỗi dòng raw là trang tới 500 chuyến: batch Arrow mặc định 10.000 dòng làm Python hết RAM
        .config("spark.sql.execution.arrow.maxRecordsPerBatch", "64")
    )
    if packages:
        builder = builder.config("spark.jars.packages", packages)
    if driver_host:
        builder = builder.config("spark.driver.host", driver_host)
    for key, value in (extra_configs or {}).items():
        builder = builder.config(key, value)
    return builder.master(master or DEFAULT_SPARK_MASTER).getOrCreate()
