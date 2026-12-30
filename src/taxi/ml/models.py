"""Giao diện model dự báo + registry trên object store (cơ chế cắm model A2).

Cắm model mới: viết class có `name`, `fit(df, valid)`, `predict(df) -> ndarray (n, len(HORIZONS))`
(df là bảng feature của `taxi.ml.features.build_features`), rồi chạy
`python -m taxi.jobs.ml_train --model my_pkg.my_module:MyModel`. Model chỉ được promote khi
WAPE trên tập holdout không tệ hơn baseline ở mọi horizon và tốt hơn model đang phục vụ.
"""

from __future__ import annotations

import importlib
import json
import logging
import pickle
from datetime import UTC, datetime
from typing import Protocol

import numpy as np
import pandas as pd

from taxi.ml.features import HORIZONS, TARGETS
from taxi.storage import MODELS, key, object_store

log = logging.getLogger(__name__)


class DemandModel(Protocol):
    name: str

    def fit(self, df: pd.DataFrame, valid: pd.DataFrame | None = None) -> DemandModel: ...

    def predict(self, df: pd.DataFrame) -> np.ndarray: ...


class SameHourBaseline:
    """Baseline A2: trung bình cùng giờ đích của 4 tuần trước."""

    name = "baseline"

    def fit(self, df: pd.DataFrame, valid: pd.DataFrame | None = None) -> SameHourBaseline:
        return self

    def predict(self, df: pd.DataFrame) -> np.ndarray:
        cols = [f"same_hour_4w_h{k}" for k in HORIZONS]
        return df[cols].fillna(0).to_numpy(dtype="float64")


BUILTIN = {
    "baseline": "taxi.ml.models:SameHourBaseline",
    "lightgbm": "taxi.ml.lgbm:LightGBMDemand",
}


def resolve(spec: str) -> DemandModel:
    """'baseline', 'lightgbm' hoặc 'module.path:ClassName' -> instance model."""
    module, _, cls = BUILTIN.get(spec, spec).partition(":")
    if not cls:
        raise ValueError(f"model không hợp lệ: {spec!r} (cần 'module:Class')")
    return getattr(importlib.import_module(module), cls)()


def evaluate(model: DemandModel, df: pd.DataFrame) -> dict:
    """MAE và WAPE theo từng horizon trên các dòng có nhãn đầy đủ."""
    df = df.dropna(subset=TARGETS)
    pred = np.clip(model.predict(df), 0, None)
    out = {"rows": len(df)}
    for i, k in enumerate(HORIZONS):
        y = df[f"y_h{k}"].to_numpy(dtype="float64")
        err = np.abs(pred[:, i] - y)
        out[f"mae_h{k}"] = round(float(err.mean()), 4) if len(y) else None
        out[f"wape_h{k}"] = round(float(err.sum() / max(y.sum(), 1e-9)), 4) if len(y) else None
    return out


# ---- registry: models/<name>/<version>/{model.pkl, meta.json}, models/current.json


def save(model: DemandModel, meta: dict) -> str:
    version = datetime.now(UTC).strftime("%Y%m%dT%H%M%S")
    fs = object_store()
    with fs.open_output_stream(key(MODELS, model.name, version, "model.pkl")) as f:
        f.write(pickle.dumps(model))
    meta = {**meta, "name": model.name, "version": version}
    with fs.open_output_stream(key(MODELS, model.name, version, "meta.json")) as f:
        f.write(json.dumps(meta, indent=2, default=str).encode())
    return version


def promote(name: str, version: str) -> None:
    with object_store().open_output_stream(key(MODELS, "current.json")) as f:
        f.write(json.dumps({"name": name, "version": version}).encode())


FALLBACK = {"name": "baseline", "version": "builtin"}


def current() -> tuple[DemandModel, dict]:
    """Model đang phục vụ; chưa train hoặc không nạp được thì dùng baseline."""
    fs = object_store()
    try:
        with fs.open_input_stream(key(MODELS, "current.json")) as f:
            ref = json.loads(f.read())
    except FileNotFoundError:
        return SameHourBaseline(), dict(FALLBACK)
    try:
        with fs.open_input_stream(key(MODELS, ref["name"], ref["version"], "model.pkl")) as f:
            model = pickle.loads(f.read())
        with fs.open_input_stream(key(MODELS, ref["name"], ref["version"], "meta.json")) as f:
            meta = json.loads(f.read())
    except (ImportError, AttributeError, pickle.UnpicklingError, OSError) as exc:
        log.warning("không nạp được model %s, dùng baseline: %s", ref, exc)
        return SameHourBaseline(), dict(FALLBACK)
    return model, meta
