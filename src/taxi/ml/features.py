"""Sinh feature cho dự báo zone x giờ (DC7). MỘT code dùng chung cho train (batch) và dự báo (O8).

Đầu vào: chuỗi (zone_id, hour, pickups) theo giờ New York. Dòng thời điểm t dùng dữ liệu tới hết
giờ t (đã quan sát) để dự báo t+1, t+2, t+3; không feature nào nhìn sang tương lai.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

HORIZONS = (1, 2, 3)
WEEK = 168
FEATURES = [
    "pickups",
    "lag_1h",
    "lag_24h",
    "lag_168h",
    "roll_24h",
    *[f"same_hour_4w_h{k}" for k in HORIZONS],
    *[f"last_week_h{k}" for k in HORIZONS],
    "hour_of_day",
    "dow",
    "month",
    "is_weekend",
    "zone_id",
]
TARGETS = [f"y_h{k}" for k in HORIZONS]
HISTORY_HOURS = 4 * WEEK  # số giờ lịch sử cần để đủ mọi feature


def complete_grid(series: pd.DataFrame, start, end, zones=None) -> pd.DataFrame:
    """Lưới đầy đủ zone x giờ trong [start, end), giờ không có chuyến = 0."""
    hours = pd.date_range(
        pd.Timestamp(start).floor("h"), pd.Timestamp(end), freq="h", inclusive="left"
    )
    zones = sorted(set(zones) if zones is not None else set(series["zone_id"]))
    grid = pd.MultiIndex.from_product([zones, hours], names=["zone_id", "hour"])
    s = series[["zone_id", "hour", "pickups"]].copy()
    s["hour"] = pd.to_datetime(s["hour"]).dt.floor("h")
    s = s.groupby(["zone_id", "hour"], as_index=False)["pickups"].sum()
    out = grid.to_frame(index=False).merge(s, on=["zone_id", "hour"], how="left")
    out["pickups"] = out["pickups"].fillna(0).astype("float64")
    return out


def build_features(grid: pd.DataFrame) -> pd.DataFrame:
    """Thêm feature + nhãn y_h1..y_h3 (NaN ở cuối chuỗi) cho lưới đã đầy đủ."""
    df = grid.sort_values(["zone_id", "hour"]).reset_index(drop=True)
    g = df.groupby("zone_id", sort=False)["pickups"]
    df["lag_1h"] = g.shift(1)
    df["lag_24h"] = g.shift(24)
    df["lag_168h"] = g.shift(WEEK)
    df["roll_24h"] = g.transform(lambda s: s.rolling(24, min_periods=1).mean())
    for k in HORIZONS:
        # cùng giờ với giờ đích t+k ở 1..4 tuần trước: pickups(t + k - 168w)
        same = [g.shift(WEEK * w - k) for w in range(1, 5)]
        df[f"same_hour_4w_h{k}"] = pd.concat(same, axis=1).mean(axis=1)
        df[f"last_week_h{k}"] = same[0]
        df[f"y_h{k}"] = g.shift(-k)
    df["hour_of_day"] = df["hour"].dt.hour
    df["dow"] = df["hour"].dt.dayofweek
    df["month"] = df["hour"].dt.month
    df["is_weekend"] = (df["dow"] >= 5).astype("int64")
    return df


def feature_matrix(df: pd.DataFrame) -> np.ndarray:
    """Ma trận feature theo thứ tự FEATURES, NaN = 0."""
    return df[FEATURES].fillna(0).to_numpy(dtype="float64")
