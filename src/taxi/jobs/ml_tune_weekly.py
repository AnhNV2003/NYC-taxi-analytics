"""Thử dự báo mùa vụ và GBT. Chọn trên tune, sau đó chấm một lần trên validation còn lại."""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.ml.feature import StringIndexer, StringIndexerModel, VectorAssembler
from pyspark.ml.regression import GBTRegressionModel, GBTRegressor
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from project_config import SIM_START
from spark_session import build_spark_session
from taxi.es import NY, zones
from taxi.jobs.b3_gold import parse_cutoff, read_gold_manifest
from taxi.jobs.ml_train_gbt import scores
from taxi.ml.data import gold_hourly

TRAIN_START = datetime(2021, 12, 1)
TUNE_START = datetime(2022, 12, 1)
TUNE_END = datetime(2023, 6, 1)
VALIDATION_END = datetime(2023, 9, 1)
WEEKS = 8
ALPHAS = (0.0, 0.25, 0.5, 1.0)
FEATURES = [
    "zone_index",
    "target_hour",
    "target_dow",
    "target_month",
    "baseline",
    "median_8w",
    "previous_week",
    "weekly_mad",
]


def weekly_table(start: datetime, end: datetime, zone_ids: list[int]) -> pa.Table:
    """Một mẫu cho mỗi zone và giờ đích. Đầu vào đã có trước cả ba giờ phát."""
    begin = start - timedelta(weeks=WEEKS)
    hours = pd.date_range(begin, end, inclusive="left", freq="h")
    series = gold_hourly(begin, end)
    wide = series.pivot_table(index="hour", columns="zone_id", values="pickups", aggfunc="sum")
    # Giờ chưa đủ dữ liệu và giờ đổi đồng hồ không phải số 0.
    known = hours.isin(wide.index)
    wall = hours.to_pydatetime()
    stable = np.array(
        [
            t.replace(tzinfo=NY, fold=0).utcoffset() == t.replace(tzinfo=NY, fold=1).utcoffset()
            for t in wall
        ]
    )
    counts = wide.reindex(index=hours, columns=zone_ids).fillna(0).to_numpy()
    slots = np.flatnonzero(hours >= start + timedelta(hours=2))
    # Mọi mốc phát h+1, h+2, h+3 đều nằm cùng tập với giờ đích.
    eligible = known[slots] & stable[slots] & stable[slots - 1] & stable[slots - 2]
    references = np.stack([slots - 168 * week for week in range(1, WEEKS + 1)])
    eligible &= (known[references] & stable[references]).all(axis=0)
    slots = slots[eligible]
    previous = counts[references[:, eligible]]
    if not len(slots):
        raise ValueError("Không có giờ đủ dữ liệu để chấm")
    median = np.median(previous, axis=0)
    n = len(zone_ids)
    target = hours[slots]
    return pa.table(
        {
            "zone_id": np.tile(zone_ids, len(target)),
            "target_hour": np.repeat(target.hour, n),
            "target_dow": np.repeat(target.day_of_week, n),
            "target_month": np.repeat(target.month, n),
            "baseline": previous[:4].mean(axis=0).ravel(),
            "median_8w": median.ravel(),
            "previous_week": previous[0].ravel().astype("float64"),
            "weekly_mad": np.median(np.abs(previous - median), axis=0).ravel(),
            "actual": counts[slots].ravel().astype("float64"),
        }
    )


def transform(frame: DataFrame, indexer: StringIndexerModel) -> DataFrame:
    cols = VectorAssembler(inputCols=FEATURES, outputCol="features")
    return (
        cols.transform(indexer.transform(frame))
        .withColumn("scale", F.greatest("median_8w", F.lit(4.0)))
        .withColumn("residual", (F.col("actual") - F.col("median_8w")) / F.col("scale"))
    )


def by_alpha(frame: DataFrame, alpha: float) -> dict:
    corrected = F.col("median_8w") + F.lit(alpha) * F.col("scale") * F.col("prediction")
    return scores(frame.withColumn("estimate", F.greatest(corrected, F.lit(0.0))), "estimate")


def tune(spark, output: Path, ids: list[int]) -> dict:
    for name, start, end in (("train", TRAIN_START, TUNE_START), ("tune", TUNE_START, TUNE_END)):
        table = weekly_table(start, end, ids)
        pq.write_table(table, output / f"{name}.parquet", compression="zstd")
    train = spark.read.parquet((output / "train.parquet").as_uri()).repartition(32)
    dev = spark.read.parquet((output / "tune.parquet").as_uri())
    indexer = StringIndexer(inputCol="zone_id", outputCol="zone_index", handleInvalid="keep").fit(
        train
    )
    indexer.write().save((output / "zone-index").as_uri())
    training = transform(train, indexer).select("features", "residual", "scale")
    model = GBTRegressor(
        labelCol="residual",
        weightCol="scale",
        lossType="absolute",
        maxDepth=4,
        maxIter=16,
        maxBins=max(32, len(indexer.labels) + 1),
        seed=7,
    ).fit(training)
    model.write().save((output / "model").as_uri())
    predict = model.transform(transform(dev, indexer)).cache()
    try:
        candidates = {str(alpha): by_alpha(predict, alpha) for alpha in ALPHAS}
        winner = min(candidates, key=lambda alpha: candidates[alpha]["wape"])
        return {
            "split": "tune",
            "train_range": [TRAIN_START.isoformat(), TUNE_START.isoformat()],
            "score_range": [TUNE_START.isoformat(), TUNE_END.isoformat()],
            "train_rows": train.count(),
            "baseline_4w": scores(predict, "baseline"),
            "median_8w": scores(predict, "median_8w"),
            "candidates": candidates,
            "selected_alpha": float(winner),
        }
    finally:
        predict.unpersist()


def validate(spark, output: Path, tuning_dir: Path, ids: list[int], end: datetime) -> dict:
    report = json.loads((tuning_dir / "report.json").read_text())
    if report["split"] != "tune" or report["score_range"][1] != TUNE_END.isoformat():
        raise ValueError("Cần báo cáo tune được khóa đúng mốc")
    alpha = report["selected_alpha"]
    if alpha not in ALPHAS:
        raise ValueError("Trọng số đã chốt không hợp lệ")
    pq.write_table(
        weekly_table(TUNE_END, end, ids), output / "validation.parquet", compression="zstd"
    )
    indexer = StringIndexerModel.load((tuning_dir / "zone-index").as_uri())
    model = GBTRegressionModel.load((tuning_dir / "model").as_uri())
    frame = spark.read.parquet((output / "validation.parquet").as_uri())
    predicted = model.transform(transform(frame, indexer)).cache()
    try:
        return {
            "split": "validation",
            "score_range": [TUNE_END.isoformat(), end.isoformat()],
            "selected_alpha": alpha,
            "baseline_4w": scores(predicted, "baseline"),
            "median_8w": scores(predicted, "median_8w"),
            "selected": by_alpha(predicted, alpha),
        }
    finally:
        predicted.unpersist()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("tune", "validate"))
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--tuning-dir", type=Path)
    args = parser.parse_args()
    if args.phase == "validate" and args.tuning_dir is None:
        parser.error("validate cần --tuning-dir")
    end = min(VALIDATION_END, parse_cutoff(SIM_START))
    manifest = read_gold_manifest()
    required = TUNE_END if args.phase == "tune" else end
    if not TUNE_START < TUNE_END < end or parse_cutoff(manifest["batch_cutoff"]) < required:
        parser.error("Gold thiếu dữ liệu lịch sử hoặc mốc chia tập không hợp lệ")
    output = args.output.resolve()
    output.mkdir(parents=True)
    ids = sorted(z for z in zones() if 0 < z < 264)
    if not ids:
        parser.error("Danh mục zone rỗng")
    spark = build_spark_session(
        "a2-weekly-tuning",
        extra_configs={
            "spark.ui.showConsoleProgress": "false",
            "spark.sql.shuffle.partitions": "32",
        },
    )
    try:
        if args.phase == "tune":
            report = tune(spark, output, ids)
        else:
            tuning = args.tuning_dir.resolve()
            frozen = json.loads((tuning / "report.json").read_text())
            if frozen["gold_run_id"] != manifest["run_id"]:
                raise ValueError("Gold đã đổi phiên bản từ lúc tune")
            report = validate(spark, output, tuning, ids, end)
        report["gold_run_id"] = manifest["run_id"]
        (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps(report), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
