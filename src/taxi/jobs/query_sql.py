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


TABLES = {
    "trips_clean": SILVER_TRIPS,
    "trips_quarantine": SILVER_QUARANTINE,
    **{name: f"{GOLD}/{name}" for name in VIEWS},
}


def register_tables(spark, selected, root=None):
    """Đăng ký view trong phiên Spark từ Silo hoặc thư mục Parquet cục bộ."""
    if missing := set(selected) - TABLES.keys():
        raise ValueError(f"Bảng không hỗ trợ: {sorted(missing)}")
    for name in selected:
        path = TABLES[name]
        uri = (Path(root) / path).resolve().as_uri() if root else s3a(path)
        spark.read.parquet(uri).createOrReplaceTempView(name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    query = parser.add_mutually_exclusive_group()
    query.add_argument("--sql")
    query.add_argument("--file", type=Path)
    parser.add_argument("--table", action="append", choices=TABLES, help="Có thể lặp lại")
    parser.add_argument("--root", type=Path, help="Thư mục cục bộ chứa silver và gold")
    parser.add_argument("--limit", type=int, default=20)
    args = parser.parse_args()
    if args.limit < 1:
        parser.error("--limit cần là số nguyên dương")
    statement = args.file.read_text(encoding="utf-8") if args.file else args.sql or DEFAULT_QUERY
    selected = args.table or ["zone_hourly_demand"]
    options = {"packages": None, "master": "local[2]"} if args.root else {}
    spark = build_spark_session("nyc-taxi-sql", **options)
    try:
        register_tables(spark, selected, args.root)
        spark.sql(statement).show(args.limit, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
