"""Đối chiếu DC3 theo tháng trên Parquet gốc, chỉ kết luận EDA khi đủ dữ liệu."""

import argparse
from pathlib import Path

from pyspark.sql import functions as F

from spark_session import build_spark_session
from taxi.dedupe import dedupe_historical
from taxi.schema import read_trip_file

MONTHS = {f"{2016 + i // 12}-{1 + i % 12:02}" for i in range(129)}
TARGETS = {"duplicates": 124491, "pairs": 2497015}


def measure(df):
    marked = dedupe_historical(df)
    dup = F.array_contains("dq_flags", "duplicate")
    unmatched = F.array_contains("dq_flags", "negative_amount")
    void = F.col("record_status") == "voided"
    neg = F.col("fare_amount") < 0
    counts = (
        marked.agg(
            F.count("*").alias("rows"),
            F.count_if(dup).alias("duplicates"),
            F.count_if(neg).alias("negative"),
            F.count_if(dup & neg).alias("negative_duplicates"),
            F.count_if(void & neg).alias("pairs"),
            F.count_if(void).alias("voided"),
            F.count_if(unmatched).alias("unmatched"),
            F.count_if((dup & void) | (unmatched & (dup | void | ~neg))).alias("conflicts"),
        )
        .first()
        .asDict()
    )
    if (
        counts["conflicts"]
        or counts["voided"] != 2 * counts["pairs"]
        or counts["negative"]
        != sum(counts[k] for k in ("negative_duplicates", "pairs", "unmatched"))
    ):
        raise ValueError(f"Số liệu DC3 không cân bằng: {counts}")
    return counts


def verify(totals, periods):
    if periods != MONTHS or totals["rows"] != 689093408 or totals["negative"] != 4967499:
        return "Chưa đủ hoặc khác bộ dữ liệu EDA v1, chưa kết luận sai số ±1%."
    for key, target in TARGETS.items():
        if abs(totals[key] - target) > target * 0.01:
            raise ValueError(f"{key} lệch quá 1%: {totals[key]} so với {target}")
    return "Cả hai chỉ số DC3 đạt sai số ±1%."


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    files = sorted(parser.parse_args().folder.rglob("yellow_tripdata_????-??.parquet"))
    if not files:
        parser.error("Không tìm thấy Parquet theo tháng")
    spark = build_spark_session(
        "DC3",
        master="local[2]",
        packages=None,
        extra_configs={
            "spark.sql.shuffle.partitions": "48",
            "spark.ui.showConsoleProgress": "false",
        },
    )
    totals = {}
    periods = set()
    try:
        for path in files:
            period = path.stem[-7:]
            if period in periods:
                raise ValueError(f"Trùng tháng {period}")
            counts = measure(read_trip_file(spark, str(path.resolve()), with_time_flags=True))
            print(period, counts, flush=True)
            periods.add(period)
            for k, v in counts.items():
                totals[k] = totals.get(k, 0) + v
        print("Tổng", totals)
        print(verify(totals, periods))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
