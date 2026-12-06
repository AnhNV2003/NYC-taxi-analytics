"""Train/đánh giá model dự báo từ gold/zone_hourly_demand, lưu registry, promote nếu không tệ hơn
baseline trên holdout.

Chạy: `python -m taxi.jobs.ml_train --model baseline --until 2023-09-01 --weeks 12`
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta

from taxi.es import zones
from taxi.ml import models
from taxi.ml.data import gold_hourly
from taxi.ml.features import HISTORY_HOURS, TARGETS, build_features, complete_grid


def run(spec: str, until: datetime, weeks: int, holdout_weeks: int, force: bool) -> dict:
    start = until - timedelta(weeks=weeks) - timedelta(hours=HISTORY_HOURS)
    series = gold_hourly(start, until)
    grid = complete_grid(series, start, until, zones=[z for z in zones() if z < 264])
    feats = build_features(grid)
    feats = feats[feats["hour"] >= start + timedelta(hours=HISTORY_HOURS)].dropna(subset=TARGETS)
    split = until - timedelta(weeks=holdout_weeks)
    train, test = feats[feats["hour"] < split], feats[feats["hour"] >= split]

    model = models.resolve(spec).fit(train)
    metrics = models.evaluate(model, test)
    base = models.evaluate(models.SameHourBaseline(), test)
    better = all(metrics[f"wape_{t[2:]}"] <= base[f"wape_{t[2:]}"] for t in TARGETS)
    meta = {
        "spec": spec,
        "trained_until": until,
        "train_rows": len(train),
        "holdout_from": split,
        "metrics": metrics,
        "baseline_metrics": base,
    }
    version = models.save(model, meta)
    promoted = better or force or model.name == "baseline"
    if promoted:
        models.promote(model.name, version)
    return {"name": model.name, "version": version, "promoted": promoted, **meta}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", default="baseline", help="'baseline' hoặc 'module:Class'")
    parser.add_argument("--until", default="2023-09-01", help="giờ New York, không bao gồm")
    parser.add_argument("--weeks", type=int, default=12, help="số tuần dữ liệu train + holdout")
    parser.add_argument("--holdout-weeks", type=int, default=2)
    parser.add_argument("--force", action="store_true", help="promote kể cả khi tệ hơn baseline")
    args = parser.parse_args()
    out = run(
        args.model,
        datetime.fromisoformat(args.until),
        args.weeks,
        args.holdout_weeks,
        args.force,
    )
    print(json.dumps(out, indent=2, default=str))


if __name__ == "__main__":
    main()
