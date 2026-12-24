"""Tỷ lệ hợp lệ DC4 trên toàn bộ dòng gốc, tính theo tháng rồi cộng số đếm."""

import argparse
from pathlib import Path

from pyspark.sql import functions as F

from spark_session import build_spark_session
from taxi.cleaning import load_rules
from taxi.jobs.b1_silver import prepare
from taxi.schema import read_trip_file


def counts(df, purposes):
    return (
        df.agg(
            F.count("*").alias("rows"),
            F.count_if(F.col("quarantine_reason").isNotNull()).alias("quarantine"),
            *[F.count_if(F.col("is_valid_" + p)).alias(p) for p in purposes],
        )
        .first()
        .asDict()
    )


def report(label, values):
    n = values["rows"]
    print(
        label,
        n,
        *(f"{k}={v} ({v / n:.3%})" if n else f"{k}=0" for k, v in values.items() if k != "rows"),
        flush=True,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    files = sorted(parser.parse_args().folder.rglob("yellow_tripdata_????-??.parquet"))
    periods = {p.stem[-7:] for p in files}
    if not files or len(periods) != len(files):
        parser.error("Cần ít nhất một file Parquet và mỗi tháng chỉ có một file")
    rules = load_rules()
    spark = build_spark_session(
        "DC4",
        master="local[2]",
        packages=None,
        extra_configs={
            "spark.sql.shuffle.partitions": "48",
            "spark.ui.showConsoleProgress": "false",
        },
    )
    total = {}
    try:
        for path in files:
            raw = read_trip_file(spark, str(path.resolve()), with_time_flags=True)
            values = counts(prepare(raw, rules), rules.purposes)
            report(path.stem[-7:], values)
            for k, v in values.items():
                total[k] = total.get(k, 0) + v
        report(f"DC4 v{rules.version} ({len(files)} tháng)", total)
        if (
            periods != {f"{2016 + i // 12}-{1 + i % 12:02}" for i in range(129)}
            or total["rows"] != 689093408
        ):
            print("Phạm vi khác bộ EDA v1, không suy rộng tỷ lệ cho toàn bộ dữ liệu.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
