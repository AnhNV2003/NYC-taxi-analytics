"""Smoke test dev stack (R2): Spark ghi/đọc Silo và Kafka; Elasticsearch, Kibana phản hồi.

Chạy: `make smoke`. Exit code 0 khi mọi kiểm tra đều đạt.
"""

from __future__ import annotations

import sys
import time
import uuid

import requests

from project_config import DEFAULT_ES_URL, DEFAULT_KAFKA_BOOTSTRAP, DEFAULT_MINIO_BUCKET
from spark_session import build_spark_session

KIBANA_URL = "http://localhost:5601"


def check(name: str, fn) -> bool:
    start = time.time()
    try:
        detail = fn()
    except Exception as exc:  # báo lỗi rồi chạy tiếp các kiểm tra khác
        print(f"FAIL {name}: {type(exc).__name__}: {str(exc).splitlines()[0]}")
        return False
    print(f"OK   {name} ({time.time() - start:.1f}s) {detail or ''}")
    return True


def main() -> int:
    run_id = uuid.uuid4().hex[:8]
    spark = build_spark_session("smoke-dev-stack")
    spark.sparkContext.setLogLevel("WARN")

    def object_store() -> str:
        path = f"s3a://{DEFAULT_MINIO_BUCKET}/_smoke/{run_id}"
        spark.range(1000).withColumnRenamed("id", "n").write.mode("overwrite").parquet(path)
        n = spark.read.parquet(path).count()
        assert n == 1000, n
        return path

    def kafka() -> str:
        topic = "raw.dlq"
        payload = f"smoke-{run_id}"
        spark.createDataFrame([(payload,)], ["value"]).write.format("kafka").option(
            "kafka.bootstrap.servers", DEFAULT_KAFKA_BOOTSTRAP
        ).option("topic", topic).save()
        rows = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", DEFAULT_KAFKA_BOOTSTRAP)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .load()
            .selectExpr("CAST(value AS STRING) AS v")
            .where(f"v = '{payload}'")
            .count()
        )
        assert rows == 1, rows
        return f"topic {topic}"

    def elasticsearch() -> str:
        index = f"smoke-{run_id}"
        url = f"{DEFAULT_ES_URL}/{index}/_doc/1?refresh=true"
        r = requests.put(url, json={"ok": True}, timeout=10)
        r.raise_for_status()
        version = requests.get(DEFAULT_ES_URL, timeout=10).json()["version"]["number"]
        requests.delete(f"{DEFAULT_ES_URL}/{index}", timeout=10).raise_for_status()
        return f"version {version}"

    def kibana() -> str:
        r = requests.get(f"{KIBANA_URL}/api/status", timeout=10)
        r.raise_for_status()
        return r.json()["status"]["overall"]["level"]

    results = [
        check("object store (s3a parquet write/read)", object_store),
        check("kafka (spark write/read)", kafka),
        check("elasticsearch", elasticsearch),
        check("kibana", kibana),
    ]
    spark.stop()
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
