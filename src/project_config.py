"""Cấu hình chung, đọc từ biến môi trường hoặc file `.env`.

Biến đã có trong môi trường được ưu tiên, nên container ghi đè được giá trị của host.
"""

from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(os.environ.get("PROJECT_ROOT", Path(__file__).resolve().parents[1]))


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

# ---- Spark ----
DEFAULT_SPARK_MASTER = os.environ.get("SPARK_MASTER", "local[*]")
DEFAULT_SPARK_DRIVER_HOST = os.environ.get("SPARK_DRIVER_HOST", "localhost")
DEFAULT_SPARK_DRIVER_BIND_ADDRESS = os.environ.get("SPARK_DRIVER_BIND_ADDRESS", "0.0.0.0")
DEFAULT_SPARK_DRIVER_MEMORY = os.environ.get("SPARK_DRIVER_MEMORY", "4g")

# ---- Object storage (Silo hoặc S3 bất kỳ; giữ tên MINIO_* cho tương thích) ----
DEFAULT_MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://localhost:9000")
DEFAULT_MINIO_BUCKET = os.environ.get("MINIO_BUCKET", "taxi-data")
DEFAULT_MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
DEFAULT_MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY", "minioadmin")

# ---- Kafka / Elasticsearch ----
DEFAULT_KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
# Client ES nhận danh sách node (ES_HOSTS, hoặc ES_URL tách bởi dấu phẩy) để không phụ thuộc 1 node.
# Gọi HTTP thô (requests/urlopen) dùng DEFAULT_ES_URL = node đầu tiên.
DEFAULT_ES_HOSTS = [
    h.strip().rstrip("/")
    for h in (
        os.environ.get("ES_HOSTS") or os.environ.get("ES_URL") or "http://localhost:9200"
    ).split(",")
    if h.strip()
]
DEFAULT_ES_URL = DEFAULT_ES_HOSTS[0]
DEFAULT_ES_REPLICAS = int(os.environ.get("ES_REPLICAS", "0"))

DEFAULT_ZONE_LOOKUP_PATH = os.environ.get(
    "ZONE_LOOKUP_PATH", str(PROJECT_ROOT / "dataset/reference/taxi_zone_lookup.csv")
)
DATASET_DIR = Path(os.environ.get("DATASET_DIR", PROJECT_ROOT / "dataset" / "parquet"))

# ---- Chia 80/20 và đồng hồ ảo ----
# Lịch sử: [HISTORICAL_START, SIM_START); giả lập: [SIM_START, SIM_END).
HISTORICAL_START = os.environ.get("HISTORICAL_START", "2016-01-01")
SIM_START = os.environ.get("SIM_START", "2023-09-01")
SIM_END = os.environ.get("SIM_END", "2026-10-01")
SIM_SPEEDUP = float(os.environ.get("SIM_SPEEDUP", "60"))

# Phải khớp Hadoop đi kèm pyspark: 4.3.0 dùng Hadoop 3.5.0, hadoop-aws 3.5.0 cần AWS SDK 2.35.4.
SPARK_VERSION = "4.3.0"
DEFAULT_SPARK_PACKAGES = os.environ.get(
    "SPARK_PACKAGES",
    ",".join(
        [
            "org.apache.hadoop:hadoop-aws:3.5.0",
            "software.amazon.awssdk:bundle:2.35.4",
            f"org.apache.spark:spark-sql-kafka-0-10_2.13:{SPARK_VERSION}",
        ]
    ),
)
DEFAULT_SPARK_IVY_DIR = os.environ.get("SPARK_IVY_DIR", str(Path.home() / ".ivy2"))
