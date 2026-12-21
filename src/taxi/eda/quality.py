"""E6: chất lượng theo hãng và độ lệch giữa hai tập tháng của Yellow Taxi."""

from __future__ import annotations

import argparse
import json
import math
from bisect import bisect_right
from collections import Counter

from pyspark.sql import functions as F

from install_dataset import format_year_month, month_range, parse_year_month
from project_config import DATASET_DIR, SIM_START
from spark_session import build_spark_session
from taxi.dedupe import dedupe_historical
from taxi.jobs.b1_silver import bronze_periods
from taxi.schema import add_derived, read_trip_file
from taxi.storage import GOLD, key, object_store

# Mốc cố định theo đơn vị gốc, mỗi khoảng bao gồm cận trái. Null là một nhóm riêng.
CUTS = {
    "trip_distance": (0, 0.01, 1, 2, 3, 5, 10, 20, 50, 100),
    "fare_amount": (0, 0.01, 5, 10, 15, 20, 30, 50, 100, 200),
    "total_amount": (0, 0.01, 5, 10, 15, 20, 30, 50, 100, 200),
    "trip_duration_min": (0, 0.01, 5, 10, 15, 20, 30, 45, 60, 120),
    "passenger_count": (0, 1, 2, 3, 4, 5, 6, 7),
    "pickup_hour": tuple(range(1, 24)),
}
CATEGORIES = ("vendor_id", "payment_type", "pu_location_id", "request_source")


def psi(left, right):
    """Tính PSI trên các nhóm có quan sát, cộng 0,5 vào mỗi ô để tránh log(0)."""
    if not left.total() or not right.total():
        raise ValueError("Cần dữ liệu ở cả hai phía của mốc chia")
    keys = left.keys() | right.keys()
    a, b = left.total() + 0.5 * len(keys), right.total() + 0.5 * len(keys)

    def contribution(k):
        p, q = (left[k] + 0.5) / a, (right[k] + 0.5) / b
        return (q - p) * math.log(q / p)

    return math.fsum(contribution(k) for k in keys)


def ks(left, right):
    """Khoảng cách lớn nhất giữa hai hàm phân phối thực nghiệm, bỏ null."""
    n, m = left.total() - left[None], right.total() - right[None]
    if not n or not m:
        return None
    a = b = 0
    distance = 0.0
    for value in sorted((left.keys() | right.keys()) - {None}):
        a += left[value]
        b += right[value]
        distance = max(distance, abs(a / n - b / m))
    return distance


def bins(counts, cuts):
    grouped = Counter()
    for value, count in counts.items():
        grouped[None if value is None else bisect_right(cuts, value)] += count
    return grouped


def compare(name, left, right):
    numeric = name in CUTS
    a, b = (bins(left, CUTS[name]), bins(right, CUTS[name])) if numeric else (left, right)
    return {
        "column": name,
        # Hai phía cùng thiếu toàn bộ dữ liệu không phải bằng chứng phân phối ổn định.
        "psi": None if left.keys() | right.keys() == {None} else psi(a, b),
        "ks": ks(left, right) if numeric else None,
        "historical_nulls": left[None],
        "simulation_nulls": right[None],
    }


def quality_by_vendor(df, period):
    """Dùng lại DC3 theo từng file, mỗi cặp hoàn tiền chỉ đếm ở phía âm."""
    flagged = dedupe_historical(df)
    pickup, dropoff = F.col("pickup_datetime"), F.col("dropoff_datetime")
    negative = F.col("fare_amount") < 0
    duplicate = F.array_contains("dq_flags", "duplicate")
    checks = {
        "payment_zero": F.col("payment_type") == 0,
        "missing_passengers": F.col("passenger_count").isNull(),
        "same_time": pickup == dropoff,
        "reversed_time": dropoff < pickup,
        "outside_month": F.date_format(pickup, "yyyy-MM") != period,
        "missing_pickup": pickup.isNull(),
        "duplicate": duplicate,
        "negative_fare": negative,
        "negative_duplicate": negative & duplicate,
        "refund_pairs": negative & (F.col("record_status") == "voided"),
        "unmatched_negative": F.array_contains("dq_flags", "negative_amount"),
    }
    return (
        flagged.groupBy("vendor_id")
        .agg(F.count("*").alias("rows"), *[F.count_if(v).alias(k) for k, v in checks.items()])
        .withColumn("period", F.lit(period))
        .orderBy("vendor_id")
    )


def frequencies(df, names, dtype):
    """Spark gộp giá trị trước khi chuyển bảng tần suất nhỏ về driver."""
    values = [
        F.struct(F.lit(name).alias("name"), F.col(name).cast(dtype).alias("value"))
        for name in names
    ]
    return (
        df.select(F.explode(F.array(*values)).alias("item"))
        .select("item.*")
        .groupBy("name", "value")
        .count()
    )


def input_paths(store, start, split, end):
    months = month_range(parse_year_month(start), parse_year_month(end))
    parse_year_month(split)
    if not start < split <= end:
        raise ValueError("Cần start < split <= end để so sánh hai giai đoạn")
    bronze = bronze_periods(store, start, end)
    paths = {}
    for year_month in months:
        period = format_year_month(year_month)
        year, month = period.split("-")
        path = DATASET_DIR / year / month / f"yellow_tripdata_{period}.parquet"
        if period in bronze:
            paths[period] = "s3a://" + bronze[period]
        elif path.is_file():
            paths[period] = str(path)
        else:
            raise FileNotFoundError(f"Thiếu file tháng {period}: {path}")
    return paths


def analyze(spark, paths, split):
    """Dùng cùng danh sách file với E1–E5. Một phía trống thì không tính độ lệch."""
    start, end = min(paths), max(paths)
    compare_sets = start < split <= end
    names = [*CUTS, *CATEGORIES]
    left = {name: Counter() for name in names}
    right = {name: Counter() for name in names}
    vendors = []
    for period, path in paths.items():
        df = read_trip_file(spark, path)
        rows = [r.asDict() for r in quality_by_vendor(df, period).collect()]
        n = sum(r["rows"] for r in rows)
        if not n:
            raise ValueError(f"File tháng {period} không có dữ liệu")
        vendors.extend(rows)
        print(f"{period}: {n:,} dòng", flush=True)
        if not compare_sets:
            continue
        counts = right if period >= split else left
        frame = add_derived(df)
        for fields, dtype in ((CUTS, "double"), (CATEGORIES, "string")):
            for r in frequencies(frame, fields, dtype).toLocalIterator():
                counts[r.name][r.value] += r["count"]
    sizes = []
    for counts, historical in ((left, True), (right, False)):
        expected = sum(r["rows"] for r in vendors if (r["period"] < split) == historical)
        sizes.append(expected)
        if compare_sets and any(counts[name].total() != expected for name in names):
            raise RuntimeError("Tổng tần suất khác số dòng thống kê theo hãng")
    return {
        "start": start,
        "split": split,
        "end": end,
        "historical_rows": sizes[0],
        "simulation_rows": sizes[1],
        "vendors": vendors,
        "drift": [compare(k, left[k], right[k]) for k in names] if compare_sets else [],
        "cuts": CUTS,
    }


def run(spark, store, start, split, end):
    report = analyze(spark, input_paths(store, start, split, end), split)
    dest = key(GOLD, "eda", "quality", f"{start}_{split}_{end}.json")
    with store.open_output_stream(dest) as file:
        file.write(json.dumps(report, indent=2, allow_nan=False).encode())
    print(dest, flush=True)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", default="2023-06")
    parser.add_argument("--split", default=SIM_START[:7])
    parser.add_argument("--end", default="2023-09")
    args = parser.parse_args()
    spark = build_spark_session("taxi-eda-quality")
    try:
        run(spark, object_store(), args.start, args.split, args.end)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
