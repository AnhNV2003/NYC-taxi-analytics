"""D1: kiểm tra sức khoẻ hệ thống Lambda trên một máy, in OK/WARN/FAIL cho từng thành phần.

Logic kiểm tra nằm ở `serving.cluster_health` (dùng chung với trang tổng quan của web quản lý
cụm); file này chỉ thêm kiểm tra bucket Silo và in kết quả. Exit code 1 nếu có FAIL.

Cụm nhiều máy (M9): có file `.env.cluster` (hoặc CLUSTER_ENV=...) thì kiểm thêm Kafka đủ broker
và không có partition thiếu replica, ES green đủ node, Spark đủ worker ALIVE, Silo sống.

Chạy: `make health` (đổi ngưỡng bằng tham số, xem `--help`).
"""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path

from project_config import PROJECT_ROOT  # nạp .env vào môi trường trước khi đọc Targets
from serving.cluster_health import (  # noqa: F401  giữ API cũ cho test
    CHECKS,
    CheckError,
    Status,
    Targets,
    check_lag,
    parse_ts,
    safe,
    under_replicated,
)


def check_bucket(t: Targets) -> Status:
    from pyarrow import fs

    from taxi.storage import BUCKET, object_store

    if object_store().get_file_info(BUCKET).type != fs.FileType.Directory:
        raise CheckError(f"không thấy bucket {BUCKET}")
    return Status("ok", f"bucket {BUCKET}")


ALL_CHECKS = [*CHECKS, ("bucket", check_bucket)]


def read_env_file(path: Path) -> dict[str, str]:
    """Đọc file KEY=VALUE (bỏ dòng trống, comment)."""
    env = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            env[key.strip()] = value.strip().strip("\"'")
    return env


def check_kafka_cluster(t: Targets) -> Status:
    from confluent_kafka.admin import AdminClient

    client = AdminClient({"bootstrap.servers": t.cluster["KAFKA_BOOTSTRAP"], "log_level": 0})
    meta = client.list_topics(timeout=10)
    want = int(t.cluster.get("KAFKA_BROKERS", "1"))
    bad = under_replicated(meta.topics)
    if len(meta.brokers) < want or bad:
        raise CheckError(f"{len(meta.brokers)}/{want} broker, thiếu replica: {bad[:5]}")
    return Status("ok", f"{want} broker, 0 partition thiếu replica")


def check_es_cluster(t: Targets) -> Status:
    from serving.cluster_health import http_json

    health = http_json(f"{t.cluster['ES_URL']}/_cluster/health", t.timeout)
    want = int(t.cluster.get("ES_NODES", "1"))
    detail = f"{health['status']}, {health['number_of_nodes']}/{want} node"
    if health["status"] != "green" or health["number_of_nodes"] < want:
        raise CheckError(detail)
    return Status("ok", detail)


def check_spark_cluster(t: Targets) -> Status:
    from spark_cluster import spark_status

    default = PROJECT_ROOT / ".spark/spark-defaults.conf"
    conf = Path(
        t.cluster.get("SPARK_CLUSTER_CONF") or os.environ.get("SPARK_CLUSTER_CONF", default)
    )
    master = spark_status(t.cluster["SPARK_MASTER_UI"], conf)
    alive = [w for w in master["workers"] if w["state"] == "ALIVE"]
    if not alive:
        raise CheckError("không có worker ALIVE")
    return Status("ok", f"{len(alive)} worker ALIVE")


def check_silo_cluster(t: Targets) -> Status:
    from serving.cluster_health import check_silo

    return check_silo(replace(t, silo_url=t.cluster["MINIO_ENDPOINT"]))


# Kiểm cụm: chỉ chạy khi .env.cluster có biến tương ứng
CLUSTER_CHECKS: list[tuple[str, str, Callable]] = [
    ("kafka-cluster", "KAFKA_BOOTSTRAP", check_kafka_cluster),
    ("es-cluster", "ES_URL", check_es_cluster),
    ("spark-cluster", "SPARK_MASTER_UI", check_spark_cluster),
    ("silo-cluster", "MINIO_ENDPOINT", check_silo_cluster),
]


def cluster_checks(env: dict[str, str]) -> list[tuple[str, Callable]]:
    return [(name, check) for name, key, check in CLUSTER_CHECKS if env.get(key)]


def run(t, checks=ALL_CHECKS) -> list[tuple[str, str, str]]:
    """Chạy lần lượt, mỗi thành phần báo riêng: (tên, level, chi tiết)."""
    results = []
    for name, check in checks:
        status = safe(check, t)
        results.append((name, status.level, status.detail))
    return results


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--crawler-minutes", type=float, default=5, help="phút thật")
    parser.add_argument("--stream-hours", type=float, default=2, help="giờ ảo")
    parser.add_argument("--forecast-hours", type=float, default=3, help="giờ ảo")
    parser.add_argument("--skip", default="", help="bỏ qua thành phần, cách nhau dấu phẩy")
    parser.add_argument(
        "--cluster-env",
        type=Path,
        default=Path(os.environ.get("CLUSTER_ENV", PROJECT_ROOT / ".env.cluster")),
    )
    args = parser.parse_args()
    skip = set(filter(None, args.skip.split(",")))
    targets = Targets.from_env(
        crawler_minutes=args.crawler_minutes,
        stream_hours=args.stream_hours,
        forecast_hours=args.forecast_hours,
        timeout=10,
    )
    checks = list(ALL_CHECKS)
    targets.cluster = {}
    if args.cluster_env.is_file():
        targets.cluster = read_env_file(args.cluster_env)
        checks += cluster_checks(targets.cluster)
    results = run(targets, [c for c in checks if c[0] not in skip])
    tags = {"ok": "OK  ", "warn": "WARN", "error": "FAIL"}
    for name, level, detail in results:
        print(f"{tags[level]}  {name:<13} {detail}")
    return 0 if all(level != "error" for _, level, _ in results) else 1


if __name__ == "__main__":
    sys.exit(main())
