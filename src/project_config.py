"""Project-wide settings.

Values come from environment variables, which may be set in a `.env` file at the project
root (see `.env.example`). Variables already set in the environment take precedence.
"""

from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _load_dotenv(path: Path) -> None:
    if not path.is_file():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip("\"'"))


_load_dotenv(PROJECT_ROOT / ".env")

DEFAULT_SPARK_MASTER = os.environ.get("SPARK_MASTER", "spark://localhost:7077")
DEFAULT_SPARK_DRIVER_HOST = os.environ.get("SPARK_DRIVER_HOST", "localhost")
DEFAULT_MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://localhost:9000")
DEFAULT_MINIO_BUCKET = os.environ.get("MINIO_BUCKET", "taxi-data")
DEFAULT_MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
DEFAULT_MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY", "minioadmin")

DEFAULT_ZONE_LOOKUP_PATH = os.environ.get(
    "ZONE_LOOKUP_PATH", str(PROJECT_ROOT / "dataset/reference/taxi_zone_lookup.csv")
)
DEFAULT_RESULTS_ROOT = PROJECT_ROOT / "results"

DEFAULT_SPARK_PACKAGES = ",".join(
    [
        "org.apache.hadoop:hadoop-aws:3.4.1",
        "software.amazon.awssdk:bundle:2.24.6",
        "org.apache.spark:spark-avro_2.13:4.0.1",
    ]
)
DEFAULT_SPARK_IVY_DIR = str(Path.home() / ".ivy2")
