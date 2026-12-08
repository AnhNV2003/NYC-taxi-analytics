"""Train thử GBT trên DC7 và so với baseline theo từng horizon."""

from __future__ import annotations

import argparse
import json
from datetime import date, datetime, time, timedelta
from pathlib import Path
from time import monotonic

from pyspark import StorageLevel
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark_session import build_spark_session
from taxi.es import NY
from taxi.ml.features import HORIZONS
from taxi.storage import ML, key, object_store

DATASET = "demand_zone_hour"
MODES = ("direct", "residual")


def dst_unsafe_origins(start: datetime, end: datetime) -> list[datetime]:
    """Các mốc có giờ đích hoặc mốc mùa vụ bị lặp hoặc thiếu do đổi giờ."""
    unsafe = set()
    day = start.date() - timedelta(weeks=4)
    while day < end.date() + timedelta(days=1):
        for hour in range(24):
            slot = datetime.combine(day, time(hour))
            if (
                slot.replace(tzinfo=NY, fold=0).utcoffset()
                == slot.replace(tzinfo=NY, fold=1).utcoffset()
            ):
                continue
            unsafe.update(slot - timedelta(hours=k) for k in (0, *HORIZONS))
            unsafe.update(
                slot + timedelta(weeks=week, hours=-k) for week in range(1, 5) for k in HORIZONS
            )
        day += timedelta(days=1)
    return sorted(slot for slot in unsafe if start <= slot < end)


def prepare(raw: DataFrame, meta: dict, train_start: date | None) -> DataFrame:
    frame = raw.where(F.col("split").isin("train", "validation"))
    if train_start:
        frame = frame.where(
            (F.col("split") == "validation") | (F.to_date("hour") >= F.lit(train_start))
        )
    unsafe = dst_unsafe_origins(
        datetime.fromisoformat(meta["start"]), datetime.fromisoformat(meta["end"])
    )
    if unsafe:
        frame = frame.where(~F.col("hour").cast("string").isin([str(slot) for slot in unsafe]))
    return frame


def horizon_frame(frame: DataFrame, horizon: int) -> tuple[DataFrame, list[str]]:
    target = F.col("hour") + F.expr(f"INTERVAL {horizon} HOURS")
    features = ["zone_index", "target_hour", "target_dow", "target_month", "baseline"]
    data = frame.select(
        "split",
        "zone_index",
        F.hour(target).alias("target_hour"),
        F.weekday(target).alias("target_dow"),
        F.month(target).alias("target_month"),
        F.col(f"same_hour_4w_h{horizon}").cast("double").alias("baseline"),
        F.col(f"y_h{horizon}").cast("double").alias("actual"),
    ).dropna(subset=["actual", "baseline"])
    return data, features


def scores(frame: DataFrame, estimate: str) -> dict:
    error = F.abs(F.col("actual") - F.col(estimate))
    row = frame.agg(
        F.count("*").alias("rows"),
        F.sum("actual").alias("total"),
        F.avg(error).alias("mae"),
        F.sum(error).alias("sum_error"),
    ).first()
    if not row.rows:
        raise ValueError("Tập validation rỗng")
    return {
        "rows": row.rows,
        "mae": row.mae,
        "wape": row.sum_error / row.total if row.total else None,
    }


def train_horizon(frame: DataFrame, horizon: int, args: argparse.Namespace, bins: int) -> dict:
    data, features = horizon_frame(frame, horizon)
    assembler = VectorAssembler(inputCols=features, outputCol="features")
    vectors = (
        assembler.transform(data)
        .select("split", "actual", "baseline", "features")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    try:
        train = vectors.where(F.col("split") == "train")
        valid = vectors.where(F.col("split") == "validation")
        report = {"train_rows": train.count(), "baseline": scores(valid, "baseline")}
        if not report["train_rows"]:
            raise ValueError("Tập train rỗng")
        for mode in args.modes:
            start = monotonic()
            label = F.col("actual") - F.col("baseline") if mode == "residual" else F.col("actual")
            model = GBTRegressor(
                labelCol="label",
                maxIter=args.max_iter,
                maxDepth=args.max_depth,
                maxBins=bins,
                seed=7,
            ).fit(train.select("features", label.alias("label")))
            predicted = model.transform(valid)
            raw = (
                F.col("prediction") + F.col("baseline")
                if mode == "residual"
                else F.col("prediction")
            )
            report[mode] = {
                **scores(predicted.withColumn("estimate", F.greatest(raw, F.lit(0.0))), "estimate"),
                "seconds": round(monotonic() - start, 1),
            }
            model.write().save((args.output / f"h{horizon}-{mode}").as_uri())
        print(json.dumps({"horizon": horizon, **report}), flush=True)
        return report
    finally:
        vectors.unpersist()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--train-start", type=date.fromisoformat)
    parser.add_argument("--horizons", nargs="+", type=int, choices=HORIZONS, default=HORIZONS)
    parser.add_argument("--modes", nargs="+", choices=MODES, default=MODES)
    parser.add_argument("--max-iter", type=int, default=12)
    parser.add_argument("--max-depth", type=int, default=5)
    args = parser.parse_args()
    if args.max_iter < 1 or not 1 <= args.max_depth <= 30:
        parser.error("Cần max-iter >= 1 và max-depth trong [1, 30].")
    if len(set(args.horizons)) != len(args.horizons) or len(set(args.modes)) != len(args.modes):
        parser.error("Mỗi horizon và mode chỉ được chọn một lần.")
    with object_store().open_input_stream(key(ML, DATASET, "_meta.json")) as handle:
        meta = json.load(handle)
    args.output = args.output.resolve()
    args.output.mkdir(parents=True)
    spark = build_spark_session(
        "a2-gbt-pilot",
        extra_configs={
            "spark.ui.showConsoleProgress": "false",
            "spark.sql.shuffle.partitions": "32",
        },
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        # DC7 có sẵn cột month trong file. Bỏ suy luận partition cùng tên.
        raw = spark.read.option("recursiveFileLookup", True).parquet(f"s3a://{meta['path']}")
        frame = prepare(raw, meta, args.train_start)
        train = frame.where(F.col("split") == "train")
        indexer = StringIndexer(
            inputCol="zone_id", outputCol="zone_index", handleInvalid="keep"
        ).fit(train)
        bins = max(32, len(indexer.labels) + 1)
        indexer.write().save((args.output / "zone-index").as_uri())
        indexed = indexer.transform(frame)
        report = {
            "dataset_version": meta["version"],
            "train_start": max(str(args.train_start or ""), meta["start"][:10]),
            "validation_start": meta["validation_start"],
            "validation_end": meta["end"],
            "max_depth": args.max_depth,
            "max_iter": args.max_iter,
            "max_bins": bins,
            "horizons": {str(h): train_horizon(indexed, h, args, bins) for h in args.horizons},
        }
        (args.output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
