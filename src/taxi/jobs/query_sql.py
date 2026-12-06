"""V2: truy vấn Spark SQL trên dữ liệu silver và gold."""

from __future__ import annotations

import argparse
from pathlib import Path

from spark_session import build_spark_session
from taxi.jobs.b4_publish import VIEWS
from taxi.storage import GOLD, SILVER_QUARANTINE, SILVER_TRIPS, s3a

DEFAULT_QUERY = """
SELECT window_start, zone_name, pickups, dropoffs
FROM zone_hourly_demand
WHERE window_start >= TIMESTAMP '2023-08-31 23:00:00'
ORDER BY pickups DESC
LIMIT 10
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    query = parser.add_mutually_exclusive_group()
    query.add_argument("--sql")
    query.add_argument("--file", type=Path)
    parser.add_argument("--table", action="append", help="Chỉ nạp bảng được nêu, có thể lặp lại")
    parser.add_argument("--limit", type=int, default=20)
    args = parser.parse_args()
    if args.limit < 1:
        parser.error("--limit cần là số nguyên dương")
    statement = args.file.read_text(encoding="utf-8") if args.file else args.sql or DEFAULT_QUERY
    tables = {
        "trips_clean": s3a(SILVER_TRIPS),
        "trips_quarantine": s3a(SILVER_QUARANTINE),
        **{name: s3a(GOLD, name) for name in VIEWS},
    }
    selected = args.table or ["zone_hourly_demand"]
    if missing := set(selected) - tables.keys():
        parser.error(f"Bảng không hỗ trợ: {sorted(missing)}")
    spark = build_spark_session("nyc-taxi-sql")
    try:
        for name in selected:
            spark.read.parquet(tables[name]).createOrReplaceTempView(name)
        spark.sql(statement).show(args.limit, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
