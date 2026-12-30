"""Train/đánh giá model dự báo A2, lưu registry kèm phiên bản DC7. Chỉ promote khi trên cùng holdout
model mới không tệ hơn baseline ở mọi horizon và tốt hơn model đang phục vụ (WAPE trung bình).

Chia theo thời gian, tính lùi từ `--until` (2023-09-01 cho đúng docs/A2_EXPERIMENTS.md):
train 365 ngày [2021-12-01, 2022-12-01), chọn cấu hình 182 ngày [.., 2023-06-01), holdout 92 ngày
[.., 2023-09-01). Dòng chỉ thuộc một tập khi cả giờ phát và giờ đích cuối nằm trong tập đó.

Chạy: `python -m taxi.jobs.ml_train --model lightgbm --until 2023-09-01`
"""

from __future__ import annotations

import argparse
import json
import logging
import tempfile
from datetime import datetime, timedelta
from importlib import metadata
from pathlib import Path

import pandas as pd
import pyarrow.dataset as ds

from taxi.jobs.b3_gold import parse_cutoff, read_gold_manifest
from taxi.ml import models
from taxi.ml.data import training_features
from taxi.ml.features import HORIZONS, TARGETS
from taxi.storage import ML, key, object_store

log = logging.getLogger(__name__)

TRAIN_DAYS, SELECT_DAYS, HOLDOUT_DAYS = 365, 182, 92
DATASET = "demand_zone_hour"
BASE_COLUMNS = ["zone_id", "hour", *TARGETS, *[f"same_hour_4w_h{k}" for k in HORIZONS]]


def windows(until: datetime) -> dict[str, tuple[datetime, datetime]]:
    holdout = until - timedelta(days=HOLDOUT_DAYS)
    select = holdout - timedelta(days=SELECT_DAYS)
    train = select - timedelta(days=TRAIN_DAYS)
    return {"train": (train, select), "selection": (select, holdout), "holdout": (holdout, until)}


def dataset_version() -> dict:
    """Phiên bản DC7 mới nhất (`ml/demand_zone_hour/_meta.json`)."""
    with object_store().open_input_stream(key(ML, DATASET, "_meta.json")) as f:
        meta = json.loads(f.read())
    fields = ("version", "path", "gold_cutoff", "rule_version", "validation_start", "test_start")
    return {k: meta.get(k) for k in fields}


def build_cache(start: datetime, end: datetime, columns: list[str], folder: Path) -> None:
    """Bảng feature theo tháng -> parquet tạm (float32) để không giữ hết trong RAM."""
    cursor = start
    while cursor < end:
        stop = min(end, (pd.Timestamp(cursor) + pd.offsets.MonthBegin()).to_pydatetime())
        frame = training_features(cursor, min(stop + timedelta(hours=max(HORIZONS)), end))
        frame = frame.loc[frame["hour"] < stop, columns]
        floats = [c for c in columns if c not in ("zone_id", "hour")]
        frame[floats] = frame[floats].astype("float32")
        frame.to_parquet(folder / f"{cursor:%Y-%m}.parquet", index=False)
        print(f"feature {cursor:%Y-%m}: {len(frame)} dòng", flush=True)
        cursor = stop


def load(folder: Path, lo: datetime, hi: datetime) -> pd.DataFrame:
    """Dòng có giờ phát và giờ đích cuối trong [lo, hi), đủ nhãn."""
    last = hi - timedelta(hours=max(HORIZONS))
    table = ds.dataset(folder).to_table(
        filter=(ds.field("hour") >= pd.Timestamp(lo)) & (ds.field("hour") <= pd.Timestamp(last))
    )
    return table.to_pandas().dropna(subset=TARGETS).reset_index(drop=True)


def mean_wape(metrics: dict) -> float:
    return sum(metrics[f"wape_h{k}"] for k in HORIZONS) / len(HORIZONS)


def better(new: dict, baseline: dict, serving: dict | None) -> bool:
    """Không tệ hơn baseline ở mọi horizon và WAPE trung bình thấp hơn model đang phục vụ."""
    if any(new[f"wape_h{k}"] > baseline[f"wape_h{k}"] for k in HORIZONS):
        return False
    return serving is None or mean_wape(new) < mean_wape(serving)


def evaluate_serving(model: models.DemandModel, meta: dict, holdout: pd.DataFrame) -> dict | None:
    """Điểm của model đang phục vụ trên holdout; None nếu chưa có hoặc model không chạy được."""
    if meta["version"] == models.FALLBACK["version"]:
        return None
    try:
        return models.evaluate(model, holdout)
    except (KeyError, ValueError, ImportError, AttributeError) as exc:
        # O8 cũng đang phải dùng baseline thay model này
        log.warning("model đang phục vụ %s không chạy được: %s", meta["version"], exc)
        return None


def run(spec: str, until: datetime, force: bool = False) -> dict:
    dataset = dataset_version()
    gold_cutoff = parse_cutoff(read_gold_manifest()["batch_cutoff"])
    if until > gold_cutoff:
        raise ValueError(f"gold mới có dữ liệu trước {gold_cutoff.isoformat()}")
    model = models.resolve(spec)
    serving, serving_meta = models.current()
    split = windows(until)
    # đủ cột cho cả model đang phục vụ để chấm hai model trên cùng holdout
    needed = [c for m in (model, serving) for c in getattr(m, "columns", [])]
    columns = list(dict.fromkeys(BASE_COLUMNS + needed))
    with tempfile.TemporaryDirectory(prefix="a2-train-") as tmp:
        folder = Path(tmp)
        build_cache(split["train"][0], until, columns, folder)
        model.fit(load(folder, *split["train"]), valid=load(folder, *split["selection"]))
        metrics, base = {}, {}
        for name in ("selection", "holdout"):
            frame = load(folder, *split[name])
            metrics[name] = models.evaluate(model, frame)
            base[name] = models.evaluate(models.SameHourBaseline(), frame)
        current = evaluate_serving(serving, serving_meta, frame)  # frame = holdout
    holdout, ref = metrics["holdout"], base["holdout"]
    promoted = better(holdout, ref, current) or force or model.name == "baseline"
    meta = {
        "spec": spec,
        "trained_until": until,
        "windows": split,
        "dataset": dataset,
        "gold_cutoff": gold_cutoff,
        "metrics": holdout,
        "selection_metrics": metrics["selection"],
        "baseline_metrics": ref,
        "baseline_selection_metrics": base["selection"],
        "serving_version": serving_meta["version"],
        "serving_metrics": current,
        "promoted": promoted,
        "model": getattr(model, "summary", {}),
        "packages": {p: metadata.version(p) for p in ("lightgbm", "pandas") if _has(p)},
    }
    version = models.save(model, meta)
    if promoted:
        models.promote(model.name, version)
    return {"name": model.name, "version": version, **meta}


def _has(package: str) -> bool:
    try:
        metadata.version(package)
    except metadata.PackageNotFoundError:
        return False
    return True


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--model", default="lightgbm", help="'baseline', 'lightgbm' hoặc 'module:Class'"
    )
    parser.add_argument("--until", default="2023-09-01", help="giờ New York, không bao gồm")
    parser.add_argument("--force", action="store_true", help="promote kể cả khi kém hơn")
    args = parser.parse_args()
    out = run(args.model, datetime.fromisoformat(args.until), args.force)
    out["model"] = {k: v for k, v in out["model"].items() if k != "features"}
    print(json.dumps(out, indent=2, default=str))


if __name__ == "__main__":
    main()
