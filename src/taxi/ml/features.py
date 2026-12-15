"""Sinh feature cho dự báo zone x giờ (DC7). MỘT code dùng chung cho train (batch) và dự báo (O8).

Đầu vào: chuỗi (zone_id, hour, pickups) theo giờ New York. Dòng thời điểm t dùng dữ liệu tới hết
giờ t (đã quan sát) để dự báo t+1, t+2, t+3; không feature nào nhìn sang tương lai.

Model A2 LightGBM cần thêm `Context` (số chuyến đã công bố tại mốc phát, thời tiết, ngày lễ, zone).
Mốc phát I = t + 1; feature giờ đích t+k chỉ đọc dữ liệu cách giờ đích ít nhất 22 giờ.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta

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


def build_features(grid: pd.DataFrame, ctx: Context | None = None) -> pd.DataFrame:
    """Thêm feature + nhãn y_h1..y_h3 (NaN ở cuối chuỗi) cho lưới đã đầy đủ.

    Có `ctx` thì thêm feature của model A2 LightGBM (xem `a2_columns`).
    """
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
    df["dow"] = df["hour"].dt.day_of_week
    df["month"] = df["hour"].dt.month
    df["is_weekend"] = (df["dow"] >= 5).astype("int64")
    if ctx is not None:
        df = pd.concat([df, _a2_features(df, ctx)], axis=1)
    return df


def feature_matrix(df: pd.DataFrame) -> np.ndarray:
    """Ma trận feature theo thứ tự FEATURES, NaN = 0."""
    return df[FEATURES].fillna(0).to_numpy(dtype="float64")


# ---- A2 LightGBM: chuyến đã công bố tại mốc phát, lịch, thời tiết, zone lân cận

A2_HISTORY_HOURS = 8 * WEEK + 72  # trung vị 8 tuần của giờ đích + cửa sổ ngày trước
# luật công bố của nguồn (conf/simulator.yaml): lấy độ trễ tối đa, không đếm chuyến chưa công bố
VENDOR_SOURCE = {1: "cmt", 6: "mh", 7: "mh"}  # hãng khác -> curb
SOURCE_DELAY_S = {"curb": 300, "mh": 30}
CMT_FILE_MINUTES = 15
WEATHER = ["temperature_2m", "precipitation", "rain", "snowfall", "wind_speed_10m", "weather_code"]
HOLIDAYS = (
    "Christmas Day",
    "Columbus Day",
    "Independence Day",
    "Juneteenth National Independence Day",
    "Labor Day",
    "Martin Luther King Jr. Day",
    "Memorial Day",
    "New Year's Day",
    "Thanksgiving Day",
    "Veterans Day",
    "Washington's Birthday",
)
# ngày cận lễ có nhu cầu khác thường (mã sau các lễ liên bang)
EVE_DAYS = ((12, 24), (12, 31), (7, 3))
NEIGHBORS = 5
CATEGORICAL = ["zone_id", "hour", "dow", "month", "holiday", "holiday_prev", "holiday_next"]
TARGET_FEATURES = [
    "hour",
    "dow",
    "month",
    "week_of_year",
    "holiday",
    "holiday_prev",
    "holiday_next",
    "payday",
    "mean4",
    "median8",
    "prev_week",
    "weekly_mad",
    "zone_d1",
    "zone_d2",
    "zone_d3",
    "zone_d1_window",
    "zone_d1_ratio",
    "borough_d1",
    "borough_d2",
    "borough_d1_ratio",
    "borough_day_ratio",
    "city_d1",
    "city_d2",
    "city_d1_ratio",
    "city_day_ratio",
]
# tín hiệu theo tuổi (giờ đón = I - tuổi): vis_* = chuyến đã công bố tại I, lag_* = số đủ
SIGNALS = {"vis_1h": 1, "vis_2h": 2, "lag_3h": 3, "lag_4h": 4, "lag_6h": 6}
SMOOTH = {"zone": 4.0, "borough": 20.0, "city": 100.0, "near": 4.0}
NEAR_SIGNALS = ("vis_1h", "vis_2h", "lag_3h", "lag_6h")
ISSUE_FEATURES = [
    "zone_id",
    *[f"zone_vis_1h_q{q}" for q in range(4)],
    *[
        f"{scope}_{s}{r}"
        for scope in ("zone", "borough", "city")
        for s in SIGNALS
        for r in ("", "_ratio")
    ],
    *[f"near_{s}{r}" for s in NEAR_SIGNALS for r in ("", "_ratio")],
    *WEATHER,
]


def a2_names() -> list[str]:
    """Tên feature của một horizon (giống nhau cho mọi horizon)."""
    return TARGET_FEATURES + ISSUE_FEATURES


def a2_columns(k: int) -> list[str]:
    """Cột trong bảng feature ứng với `a2_names()` cho horizon k."""
    return [f"{c}_h{k}" for c in TARGET_FEATURES] + ISSUE_FEATURES


@dataclass
class Context:
    visibility: pd.DataFrame  # từ `trip_visibility`
    weather: pd.DataFrame  # time (giờ New York) + WEATHER
    holidays: dict[date, str]
    zones: pd.DataFrame  # LocationID, borough, lat, lon


def published_at(source: pd.Series, dropoff: pd.Series) -> pd.Series:
    """Mốc muộn nhất nguồn công bố chuyến (theo giờ trả khách)."""
    delay = source.map(SOURCE_DELAY_S).fillna(SOURCE_DELAY_S["curb"])
    out = dropoff + pd.to_timedelta(delay.to_numpy(), unit="s")
    cmt = (source == "cmt").to_numpy()
    window = f"{CMT_FILE_MINUTES}min"
    out[cmt] = dropoff[cmt].dt.floor(window) + pd.Timedelta(window)
    return out


def trip_visibility(trips: pd.DataFrame) -> pd.DataFrame:
    """Chuyến (pickup, dropoff, zone_id, source) -> số chuyến theo zone x giờ đón đã công bố.

    vis1_q0..q3: đón trong giờ h (theo 15 phút), công bố trước h+1; vis2: công bố trước h+2.
    """
    cols = ["zone_id", "hour", *[f"vis1_q{q}" for q in range(4)], "vis2"]
    if trips.empty:
        return pd.DataFrame(columns=cols)
    pickup = pd.to_datetime(trips["pickup"], utc=True)
    dropoff = pd.to_datetime(trips["dropoff"], utc=True)
    dropoff = dropoff.where(dropoff > pickup, pickup)
    published = published_at(trips["source"].reset_index(drop=True), dropoff.reset_index(drop=True))
    start = pickup.dt.floor("h").reset_index(drop=True)
    frame = pd.DataFrame(
        {
            "zone_id": trips["zone_id"].astype("int64").to_numpy(),
            "hour": start.dt.tz_convert("America/New_York").dt.tz_localize(None),
            "q": (pickup.dt.minute // 15).to_numpy(),
            "vis1": (published <= start + pd.Timedelta(hours=1)).astype("int64"),
            "vis2": (published <= start + pd.Timedelta(hours=2)).astype("int64"),
        }
    )
    quarters = frame.pivot_table(
        index=["zone_id", "hour"], columns="q", values="vis1", aggfunc="sum", fill_value=0
    ).reindex(columns=range(4), fill_value=0)
    quarters.columns = [f"vis1_q{q}" for q in range(4)]
    vis2 = frame.groupby(["zone_id", "hour"])["vis2"].sum()
    return quarters.join(vis2).reset_index()[cols]


def _lag(a: np.ndarray, s: int) -> np.ndarray:
    """a[t - s] theo trục giờ (s > 0), NaN khi thiếu lịch sử."""
    out = np.full_like(a, np.nan)
    out[s:] = a[:-s]
    return out


def _window(a: np.ndarray, first: int, width: int) -> np.ndarray:
    """Trung bình a[t - first - width + 1 .. t - first]."""
    return np.mean([_lag(a, first + i) for i in range(width)], axis=0)


def _weekly(a: np.ndarray, s: int, weeks=range(1, 5)) -> list[np.ndarray]:
    return [_lag(a, s + WEEK * w) for w in weeks]


def _ratio(x: np.ndarray, base: np.ndarray, smooth: float) -> np.ndarray:
    return (x + smooth) / (base + smooth)


def _neighbor_weights(zones: pd.DataFrame, ids: np.ndarray) -> np.ndarray:
    """Ma trận trọng số Z x Z: 5 zone gần nhất theo tâm zone, nghịch đảo khoảng cách."""
    points = np.array(zones.set_index("LocationID").reindex(ids)[["lat", "lon"]], dtype="float64")
    points[:, 1] *= np.cos(np.deg2rad(np.nanmean(points[:, 0])))
    dist = np.linalg.norm(points[:, None, :] - points[None, :, :], axis=2) * 111
    dist = np.nan_to_num(dist, nan=np.inf)
    np.fill_diagonal(dist, np.inf)
    nearest = np.argsort(dist, axis=1)[:, :NEIGHBORS]
    w = 1 / (np.maximum(np.take_along_axis(dist, nearest, axis=1), 0.3) + 0.3)
    w[~np.isfinite(w)] = 0
    out = np.zeros((len(ids), len(ids)))
    np.put_along_axis(out, nearest, w / np.maximum(w.sum(axis=1, keepdims=True), 1e-9), axis=1)
    return out


def _holiday_codes(days: pd.DatetimeIndex, holidays: dict[date, str]) -> np.ndarray:
    codes = {d: HOLIDAYS.index(n) + 1 for d, n in holidays.items() if n in HOLIDAYS}
    eve = {md: len(HOLIDAYS) + 1 + i for i, md in enumerate(EVE_DAYS)}
    return np.array(
        [codes.get(d.date(), eve.get((d.month, d.day), 0)) for d in days], dtype="float32"
    )


def _a2_features(df: pd.DataFrame, ctx: Context) -> pd.DataFrame:
    """Feature A2 trên lưới đã sắp theo (zone, giờ); tính trên ma trận giờ x zone."""
    ids = df["zone_id"].unique()
    hours = pd.DatetimeIndex(df["hour"].iloc[: len(df) // len(ids)])
    n_h, n_z = len(hours), len(ids)
    if len(df) != n_h * n_z:
        raise ValueError("lưới zone x giờ không đầy đủ")
    counts = df["pickups"].to_numpy(dtype="float32").reshape(n_z, n_h).T
    zones = ctx.zones.set_index("LocationID").reindex(ids)
    borough = pd.factorize(zones["borough"].fillna("Unknown"))[0]
    onehot = np.eye(borough.max() + 1, dtype="float32")[borough]
    near = _neighbor_weights(ctx.zones, ids).astype("float32").T

    vis = ctx.visibility.set_index(["zone_id", "hour"])
    full = pd.MultiIndex.from_product([ids, hours], names=["zone_id", "hour"])
    vis = vis[~vis.index.duplicated()].reindex(full, fill_value=0)

    def wide(col: str) -> np.ndarray:
        return vis[col].to_numpy(dtype="float32").reshape(n_z, n_h).T

    quarters = [wide(f"vis1_q{q}") for q in range(4)]
    # tín hiệu tại dòng t (I = t + 1): giờ đón I - tuổi = t + 1 - tuổi
    signals = {
        "vis_1h": sum(quarters),
        "vis_2h": _lag(wide("vis2"), 1),
        **{name: _lag(counts, age - 1) for name, age in SIGNALS.items() if age > 2},
    }
    scopes = {
        "zone": lambda a: a,
        "borough": lambda a: (a @ onehot) @ onehot.T,
        "city": lambda a: np.repeat(a.sum(axis=1, keepdims=True), n_z, axis=1),
        "near": lambda a: a @ near,
    }
    out: dict[str, np.ndarray] = {}
    for q in range(4):
        out[f"zone_vis_1h_q{q}"] = quarters[q]
    for scope, agg in scopes.items():
        names = NEAR_SIGNALS if scope == "near" else SIGNALS
        for name in names:
            # mẫu số: số đủ cùng giờ đón 1..4 tuần trước
            base = np.mean(_weekly(agg(counts), SIGNALS[name] - 1), axis=0)
            value = agg(signals[name])
            out[f"{scope}_{name}"] = value
            out[f"{scope}_{name}_ratio"] = _ratio(value, base, SMOOTH[scope])
    weather = ctx.weather.drop_duplicates("time", keep="last").set_index("time")
    weather = weather.reindex(hours)
    for col in WEATHER:
        out[col] = np.repeat(weather[col].to_numpy(dtype="float32")[:, None], n_z, axis=1)

    by_zone = counts
    by_borough = scopes["borough"](counts)
    by_city = scopes["city"](counts)
    for k in HORIZONS:
        target = hours + pd.Timedelta(hours=k)
        days = target.normalize()
        cal = {
            "hour": target.hour,
            "dow": target.day_of_week,
            "month": target.month,
            "week_of_year": target.isocalendar().week.to_numpy(),
            "holiday": _holiday_codes(days, ctx.holidays),
            "holiday_prev": _holiday_codes(days - timedelta(days=1), ctx.holidays),
            "holiday_next": _holiday_codes(days + timedelta(days=1), ctx.holidays),
            "payday": (days.day <= 2) | (days.day >= days.days_in_month - 1) | (days.day == 15),
        }
        for name, value in cal.items():
            col = np.asarray(value, dtype="float32")[:, None]
            out[f"{name}_h{k}"] = np.repeat(col, n_z, axis=1)
        # giờ đích t+k: mốc cùng giờ tuần trước = lag(168w - k)
        past = np.stack(_weekly(by_zone, -k, range(1, 9)))
        median = np.median(past, axis=0)
        out[f"mean4_h{k}"] = past[:4].mean(axis=0)
        out[f"median8_h{k}"] = median
        out[f"prev_week_h{k}"] = past[0]
        out[f"weekly_mad_h{k}"] = np.median(np.abs(past - median), axis=0)
        for scope, a in (("zone", by_zone), ("borough", by_borough), ("city", by_city)):
            out[f"{scope}_d1_h{k}"] = _lag(a, 24 - k)
            out[f"{scope}_d2_h{k}"] = _lag(a, 48 - k)
            smooth = SMOOTH["zone"] if scope == "zone" else 10.0
            # 5 giờ quanh giờ đích hôm trước (t+k-26 .. t+k-22)
            window = _window(a, 22 - k, 5)
            same = np.mean([_window(a, 22 - k + WEEK * w, 5) for w in range(1, 5)], axis=0)
            out[f"{scope}_d1_ratio_h{k}"] = _ratio(window, same, smooth)
            if scope == "zone":
                out[f"zone_d3_h{k}"] = _lag(a, 72 - k)
                out[f"zone_d1_window_h{k}"] = window
            else:
                day = _window(a, 24 - k, 24)
                same_day = np.mean([_window(a, 24 - k + WEEK * w, 24) for w in range(1, 5)], axis=0)
                out[f"{scope}_day_ratio_h{k}"] = _ratio(day, same_day, smooth)
    out["zone_id"] = np.repeat(ids[None, :], n_h, axis=0)
    # ma trận giờ x zone -> thứ tự dòng (zone, giờ) của df
    cols = [c for k in HORIZONS for c in a2_columns(k)]
    data = {c: np.asarray(out[c], dtype="float32").T.ravel() for c in dict.fromkeys(cols)}
    data.pop("zone_id")
    return pd.DataFrame(data, index=df.index)
