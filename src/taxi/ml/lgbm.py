"""Model A2 đang phục vụ: LightGBM cho từng horizon + model riêng cho zone đông khách.

Cấu hình rút từ các lượt khóa trong docs/A2_EXPERIMENTS.md (lượt 2, 5, 7, 8, 9, 11), chỉ giữ feature
dựng được lúc phục vụ bằng `taxi.ml.features` (xem mục "Cấu hình đang phục vụ").
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from taxi.ml.features import CATEGORICAL, HORIZONS, a2_columns, a2_names

PARAMS = {
    "objective": "regression_l1",
    "metric": "l1",
    "num_leaves": 95,
    "min_data_in_leaf": 160,
    "max_bin": 127,
    "learning_rate": 0.075,
    "seed": 7,
    "num_threads": 6,
    "verbosity": -1,
    "force_col_wise": True,
}
BUSY_PARAMS = {**PARAMS, "min_data_in_leaf": 100}
ROUNDS = 1200
EARLY_STOP = 32
BUSY_MIN_MEAN = 30.0  # zone đông khách: trung bình >= 30 chuyến/giờ trên train
SHARES = (0.5, 0.75, 1.0)  # phần LightGBM khi phối với trung vị 8 tuần
BUSY_WEIGHTS = (0.0, 0.25, 0.5, 0.75, 1.0)


def wape(y: np.ndarray, p: np.ndarray) -> float:
    return float(np.abs(y - p).sum() / max(float(y.sum()), 1e-9))


class LightGBMDemand:
    """Mỗi horizon: model chung phối với trung vị 8 tuần, rồi phối model riêng ở zone đông khách."""

    name = "lightgbm"

    def __init__(self) -> None:
        self.boosters: dict[int, object] = {}
        self.busy_boosters: dict[int, object] = {}
        self.shares: dict[int, float] = {}
        self.busy_weights: dict[int, float] = {}
        self.busy_zones: list[int] = []
        self.summary: dict = {}

    @property
    def columns(self) -> list[str]:
        """Cột cần có trong bảng feature."""
        return list(dict.fromkeys(c for k in HORIZONS for c in a2_columns(k)))

    @staticmethod
    def _matrix(df: pd.DataFrame, k: int) -> np.ndarray:
        return df[a2_columns(k)].to_numpy(dtype="float32")

    def _train(self, params, df, valid, k):
        import lightgbm as lgb

        names = a2_names()
        x, y = self._matrix(df, k), df[f"y_h{k}"].to_numpy(dtype="float32")
        train = lgb.Dataset(x, y, feature_name=names, categorical_feature=CATEGORICAL)
        xv = self._matrix(valid, k)
        check = lgb.Dataset(xv, valid[f"y_h{k}"].to_numpy(dtype="float32"), reference=train)
        booster = lgb.train(
            params,
            train,
            num_boost_round=ROUNDS,
            valid_sets=[check],
            callbacks=[lgb.early_stopping(EARLY_STOP, verbose=False)],
        )
        return booster, np.maximum(booster.predict(xv, num_iteration=booster.best_iteration), 0)

    def fit(self, df: pd.DataFrame, valid: pd.DataFrame | None = None) -> LightGBMDemand:
        """Train trên `df`; dừng sớm và chọn tỉ lệ phối trên `valid` (bắt buộc)."""
        if valid is None:
            raise ValueError("LightGBMDemand cần tập valid để dừng sớm và chọn tỉ lệ phối")
        mean = df.groupby("zone_id")["y_h1"].mean()
        self.busy_zones = sorted(int(z) for z in mean[mean >= BUSY_MIN_MEAN].index)
        busy_train = df["zone_id"].isin(self.busy_zones).to_numpy()
        busy_valid = valid["zone_id"].isin(self.busy_zones).to_numpy()
        for k in HORIZONS:
            y = valid[f"y_h{k}"].to_numpy(dtype="float64")
            median = valid[f"median8_h{k}"].fillna(0).to_numpy(dtype="float64")
            booster, pred = self._train(PARAMS, df, valid, k)
            scores = {s: wape(y, s * pred + (1 - s) * median) for s in SHARES}
            share = min(scores, key=scores.get)
            blend = share * pred + (1 - share) * median
            busy, busy_pred = self._train(BUSY_PARAMS, df[busy_train], valid[busy_valid], k)
            weights = {}
            for w in BUSY_WEIGHTS:
                p = blend.copy()
                p[busy_valid] = w * busy_pred + (1 - w) * blend[busy_valid]
                weights[w] = wape(y, p)
            weight = min(weights, key=weights.get)
            self.boosters[k], self.busy_boosters[k] = booster, busy
            self.shares[k], self.busy_weights[k] = share, weight
            self.summary[f"h{k}"] = {
                "best_iteration": booster.best_iteration,
                "busy_best_iteration": busy.best_iteration,
                "median8_share": round(1 - share, 2),
                "busy_weight": weight,
                "selection_wape_global": round(scores[share], 6),
                "selection_wape": round(weights[weight], 6),
            }
        self.summary["busy_zones"] = len(self.busy_zones)
        self.summary["features"] = a2_names()
        return self

    def predict(self, df: pd.DataFrame) -> np.ndarray:
        busy = df["zone_id"].isin(self.busy_zones).to_numpy()
        out = np.zeros((len(df), len(HORIZONS)))
        for i, k in enumerate(HORIZONS):
            x = self._matrix(df, k)
            booster = self.boosters[k]
            p = np.maximum(booster.predict(x, num_iteration=booster.best_iteration), 0)
            median = df[f"median8_h{k}"].fillna(0).to_numpy(dtype="float64")
            p = self.shares[k] * p + (1 - self.shares[k]) * median
            if busy.any():
                b = self.busy_boosters[k]
                q = np.maximum(b.predict(x[busy], num_iteration=b.best_iteration), 0)
                w = self.busy_weights[k]
                p[busy] = w * q + (1 - w) * p[busy]
            out[:, i] = p
        return out
