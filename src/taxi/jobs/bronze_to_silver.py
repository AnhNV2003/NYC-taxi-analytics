"""B1 dùng chung cho spark-submit và DAG lambda_recompute."""

import argparse
import json
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from pyarrow import fs
from pyspark.sql import SparkSession

from project_config import HISTORICAL_START, SIM_START
from spark_session import build_spark_session
from taxi.adapters.spark import parse_values, trips_of
from taxi.jobs import b1_silver as b1
from taxi.jobs.common import default_run_id
from taxi.storage import BRONZE_CRAWL, key, object_store, s3a

NY = ZoneInfo("America/New_York")


def local_time(value: str) -> datetime:
    """Mốc không có offset được hiểu theo giờ New York."""
    dt = datetime.fromisoformat(value)
    return dt.replace(tzinfo=NY) if dt.tzinfo is None else dt.astimezone(NY)


def history_end(batch_cutoff: str) -> str:
    """Chỉ lấy tháng lịch sử, không ghi đè tháng đầu tiên của crawl."""
    start = local_time(SIM_START)
    last = start.replace(day=1) - timedelta(days=1)
    return min(last.strftime("%Y-%m"), local_time(batch_cutoff).strftime("%Y-%m"))


def run(spark: SparkSession, run_id: str, batch_cutoff: str, *, force: bool = False) -> dict:
    edge = local_time(batch_cutoff)
    if edge <= local_time(HISTORICAL_START):
        raise ValueError("batch_cutoff phải sau mốc bắt đầu lịch sử")
    cutoff = edge.isoformat()
    rows = b1.run_historical(
        spark, HISTORICAL_START[:7], history_end(cutoff), run_id, force, batch_cutoff=cutoff
    )
    totals = {
        k: sum(r.get(k, 0) for r in rows)
        for k in ("rows_bronze", "rows_silver", "rows_quarantine", "rows_deferred")
    }
    if edge <= local_time(SIM_START):
        return totals
    # Chỉ đọc archive S4, không lấy dữ liệu trực tiếp từ Kafka.
    files = object_store().get_file_info(
        fs.FileSelector(key(BRONZE_CRAWL), recursive=True, allow_not_found=True)
    )
    if any(f.type == fs.FileType.File and f.path.endswith(".parquet") for f in files):
        raw = spark.read.parquet(s3a(BRONZE_CRAWL))
        crawl = b1.write_crawl(spark, trips_of(parse_values(raw)), run_id, cutoff)
        totals.update({f"crawl_{k}": v for k, v in crawl.items()})
    return totals


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-cutoff", "--batch_cutoff", required=True)
    parser.add_argument("--run-id", default=default_run_id("b1"))
    parser.add_argument("--force", action="store_true", help="Tính lại các tháng lịch sử")
    args = parser.parse_args()
    spark = build_spark_session("bronze-to-silver", extra_configs=b1.SPARK_CONFIGS)
    try:
        print(json.dumps(run(spark, args.run_id, args.batch_cutoff, force=args.force)))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
