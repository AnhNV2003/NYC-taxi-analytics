"""E7: tổng hợp E1–E6, tách kết quả tính lại khỏi khảo sát EDA v1."""

import argparse
import json
import math
from collections import Counter
from pathlib import Path

from pyspark.sql import functions as F

from install_dataset import parse_year_month
from project_config import PROJECT_ROOT, SIM_START
from spark_session import build_spark_session
from taxi.eda import profile, quality
from taxi.schema import add_derived, read_trip_file
from taxi.storage import GOLD, key, object_store, s3a


def demand(frame, period):
    """Đếm lượt đón trong tháng nguồn tại các zone NYC, chưa khử trùng."""
    valid = frame.where(
        (F.date_format("pickup_datetime", "yyyy-MM") == period)
        & F.col("pu_location_id").between(1, 263)
        & F.col("trip_distance").between(0, 100)
        & F.col("fare_amount").between(0, 1000)
        & (F.col("total_amount") > 0)
        & F.col("trip_duration_min").between(1, 240)
    )
    hours, zones = Counter(), Counter()
    for row in valid.groupBy("pickup_hour", "pu_location_id").count().collect():
        hours[row.pickup_hour] += row["count"]
        zones[row.pu_location_id] += row["count"]

    def ranked(counts):
        return sorted(counts.items(), key=lambda item: (-item[1], item[0]))

    top = ranked(zones)[:10]
    return dict(
        valid=hours.total(),
        hourly=[hours[h] for h in range(24)],
        peak_hour=ranked(hours)[0][0] if hours else None,
        top_zones=top,
        top10_share=sum(n for _, n in top) / hours.total() if hours else None,
    )


def summarize(spark, paths, output, quality_report):
    """Đọc đúng các partition của lần chạy, kể cả khi Gold còn tháng cũ."""
    months = {}
    for period, path in sorted(paths.items()):

        def read(name, period=period):
            return spark.read.parquet(f"{output}/{name}/period={period}").collect()

        fields = read("column_profile")
        stats = read("thresholds")
        vendors = [v for v in quality_report["vendors"] if v["period"] == period]
        n = sum(v["rows"] for v in vendors)
        if not n or not fields or not stats or any(r.rows != n for r in fields + stats):
            raise ValueError(f"{period}: số dòng E1, E2 và E6 không khớp")
        corr = []
        for row in read("correlations"):
            item = row.asDict()
            if item["pearson"] is not None and not math.isfinite(item["pearson"]):
                item["pearson"] = None
            corr.append(item)
        months[period] = dict(
            rows=n,
            columns=len(fields),
            missing_passengers=sum(v["missing_passengers"] for v in vendors),
            thresholds={r.measure: r.asDict() for r in stats},
            correlations=corr,
            demand=demand(add_derived(read_trip_file(spark, path)), period),
        )
    return {"months": months, "quality": quality_report}


def run(spark, start, split, end, folder, *, local=False, publish=False):
    parse_year_month(split)
    paths = profile.input_paths(start, end, local=local)
    folder = Path(folder).resolve()
    folder.mkdir(parents=True, exist_ok=True)
    output = str(folder / "gold" / "eda") if local else s3a(GOLD, "eda")
    profile.run(spark, start, end, True, publish, paths=paths, output=output)
    metrics = quality.analyze(spark, paths, split)
    result = summarize(spark, paths, output, metrics)
    stem = f"{start}_{split}_{end}.json"
    for name, data in (("quality", metrics), ("report", result)):
        payload = json.dumps(data, ensure_ascii=False, allow_nan=False, indent=2).encode()
        if not local:
            with object_store().open_output_stream(key(GOLD, "eda", name, stem)) as handle:
                handle.write(payload)
        directory = folder / "gold" / "eda" / name
        directory.mkdir(parents=True, exist_ok=True)
        (directory / stem).write_bytes(payload)
    print(f"Báo cáo E7: {folder / 'gold' / 'eda' / 'report' / stem}")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", default="2023-06")
    parser.add_argument("--split", default=SIM_START[:7])
    parser.add_argument("--end", default="2023-09")
    parser.add_argument("--folder", type=Path, default=PROJECT_ROOT / "dataset" / "TV1-E7")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--local", action="store_true")
    mode.add_argument("--publish", action="store_true")
    args = parser.parse_args()
    options = (
        {
            "master": "local[2]",
            "packages": None,
            "extra_configs": {
                "spark.sql.shuffle.partitions": "8",
                "spark.ui.showConsoleProgress": "false",
            },
        }
        if args.local
        else {}
    )
    spark = build_spark_session("taxi-eda-report", **options)
    try:
        run(
            spark,
            args.start,
            args.split,
            args.end,
            args.folder,
            local=args.local,
            publish=args.publish,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
