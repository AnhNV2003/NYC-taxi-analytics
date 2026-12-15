"""E4: xu hướng, mùa vụ, ngày bất thường, điểm gãy cấu trúc và baseline dự báo cho A2."""

from __future__ import annotations

import numpy as np
import pandas as pd

NY = "America/New_York"
EVENTS = {
    "congestion_surcharge": "2019-02-01",
    "covid_pause": "2020-03-22",
    "fare_increase": "2022-12-19",
    "cbd_fee": "2025-01-05",
}
WINDOW_DAYS = 56
ACF_LAGS = (1, 2, 3, 24, 48, 168, 336)


def daily_series(daily: pd.DataFrame) -> pd.DataFrame:
    """Bảng daily gộp theo ngày, đủ mọi ngày trong khoảng (ngày thiếu = NaN)."""
    out = daily.groupby("pickup_date").sum()
    out.index = pd.DatetimeIndex(out.index)
    return out.reindex(pd.date_range(out.index.min(), out.index.max(), freq="D"))


def yearly(days: pd.DataFrame) -> pd.DataFrame:
    """KPI theo năm từ bảng ngày."""
    y = days.groupby(days.index.year).sum(min_count=1)
    return (
        pd.DataFrame(
            {
                "trips": y.trips,
                "days": days.trips.groupby(days.index.year).count(),
                "revenue": y.revenue,
                "avg_fare": y.fare_sum / y.n_fare,
                "avg_total": y.revenue / y.n_fare,
                "avg_miles": y.miles / y.n_duration,
                "avg_minutes": y.minutes / y.n_duration,
                "avg_mph": 60 * y.miles / y.minutes,
                "card_share": y.card_trips / y.trips,
                "unknown_payment_share": y.unknown_payment_trips / y.trips,
                "airport_share": y.airport_pickups / y.trips,
            }
        )
        .rename_axis("year")
        .reset_index()
    )


def city_hourly(zone_hour: pd.DataFrame) -> pd.Series:
    """Số chuyến đón toàn thành phố theo giờ (chỉ số UTC, đủ mọi giờ)."""
    s = zone_hour.groupby("hour_start").pickups.sum()
    full = pd.date_range(s.index.min(), s.index.max(), freq="h")
    return s.reindex(full, fill_value=0)


def seasonality(city: pd.Series) -> pd.DataFrame:
    """Trung bình chuyến/giờ theo năm × tháng × thứ × giờ (giờ New York)."""
    local = city.index.tz_convert(NY)
    frame = pd.DataFrame(
        {
            "year": local.year,
            "month": local.month,
            "day_of_week": local.day_of_week + 1,
            "hour": local.hour,
            "trips": city.to_numpy(),
        }
    )
    keys = ["year", "month", "day_of_week", "hour"]
    out = frame.groupby(keys).trips.agg(["sum", "count", "mean"]).reset_index()
    return out.rename(columns={"sum": "trips", "count": "hours", "mean": "avg_trips"})


def same_weekday_z(series: pd.Series, weeks: int = 8) -> pd.DataFrame:
    """z-score so với cùng thứ trong `weeks` tuần trước (không dùng chính ngày đang xét)."""
    history = pd.concat([series.shift(7 * i) for i in range(1, weeks + 1)], axis=1)
    mean, std = history.mean(axis=1), history.std(axis=1)
    z = (series - mean) / std.where(std > 0)
    z = z.where(history.count(axis=1) == weeks)
    return pd.DataFrame({"trips": series, "expected": mean, "stddev": std, "z": z})


def anomalous_days(
    days: pd.DataFrame, holidays: pd.DataFrame, weather: pd.DataFrame, threshold: float = 3.0
) -> pd.DataFrame:
    """Ngày |z| ≥ ngưỡng, kèm ngày lễ và thời tiết xấu (mưa ≥ 20 mm/ngày hoặc có tuyết)."""
    scored = same_weekday_z(days.trips)
    flagged = scored.loc[scored.z.abs() >= threshold].copy()
    names = holidays.groupby(pd.to_datetime(holidays.date)).holiday.agg(", ".join)
    wx = weather.assign(day=pd.to_datetime(weather.time).dt.normalize()).groupby("day")
    wx = wx.agg(precip_mm=("precipitation", "sum"), snow_cm=("snowfall", "sum"))
    flagged = flagged.join(wx).assign(holiday=names.reindex(flagged.index).to_numpy())
    severe = (flagged.precip_mm >= 20) | (flagged.snow_cm > 0)
    flagged["reason"] = np.select(
        [flagged.holiday.notna(), severe], ["holiday", "severe_weather"], "unexplained"
    )
    flagged["day_of_week"] = flagged.index.day_of_week + 1
    return flagged.rename_axis("date").reset_index()


def _window_kpis(days: pd.DataFrame, start: pd.Timestamp, end: pd.Timestamp) -> dict:
    w = days.loc[start : end - pd.Timedelta(days=1)]
    return {
        "trips_per_day": w.trips.mean(),
        "avg_fare": w.fare_sum.sum() / w.n_fare.sum(),
        "avg_total": w.revenue.sum() / w.n_fare.sum(),
        "avg_miles": w.miles.sum() / w.n_duration.sum(),
        "avg_mph": 60 * w.miles.sum() / w.minutes.sum(),
    }


def structural_breaks(days: pd.DataFrame, events: dict = EVENTS) -> pd.DataFrame:
    """So 8 tuần trước/sau mốc, khử mùa vụ bằng cùng cửa sổ năm trước (dịch 364 ngày)."""
    span, year = pd.Timedelta(days=WINDOW_DAYS), pd.Timedelta(days=364)
    rows = []
    for event, day in events.items():
        t = pd.Timestamp(day)
        windows = {
            "before": (t - span, t),
            "after": (t, t + span),
            "before_ly": (t - span - year, t - year),
            "after_ly": (t - year, t + span - year),
        }
        kpi = {name: _window_kpis(days, *bounds) for name, bounds in windows.items()}
        for metric in kpi["before"]:
            v = {name: kpi[name][metric] for name in windows}
            rows.append(
                {
                    "event": event,
                    "date": day,
                    "metric": metric,
                    **v,
                    "change": v["after"] / v["before"] - 1,
                    "yoy_adjusted_change": (v["after"] / v["after_ly"])
                    / (v["before"] / v["before_ly"])
                    - 1,
                }
            )
    return pd.DataFrame(rows)


def autocorrelation(city: pd.Series, zones: pd.DataFrame, lags=ACF_LAGS) -> pd.DataFrame:
    """ACF của chuỗi toàn thành phố và trung bình ACF các zone, theo từng lag (giờ)."""
    rows = []
    for lag in lags:
        zone_acf = [zones[c].autocorr(lag) for c in zones.columns if zones[c].std() > 0]
        rows.append(
            {"lag_hours": lag, "city": city.autocorr(lag), "zone_mean": float(np.nanmean(zone_acf))}
        )
    return pd.DataFrame(rows)


def zone_matrix(zone_hour: pd.DataFrame, start, end, zones) -> pd.DataFrame:
    """Ma trận giờ × zone (đủ lưới, thiếu = 0) từ 4 tuần trước `start` đến trước `end`."""
    lo = pd.Timestamp(start, tz=NY).tz_convert("UTC") - pd.Timedelta(weeks=4)
    hi = pd.Timestamp(end, tz=NY).tz_convert("UTC")
    part = zone_hour.loc[(zone_hour.hour_start >= lo) & (zone_hour.hour_start < hi)]
    wide = part.pivot_table(index="hour_start", columns="zone_id", values="pickups", aggfunc="sum")
    return wide.reindex(
        index=pd.date_range(lo, hi, freq="h", inclusive="left"), columns=zones, fill_value=0
    ).fillna(0)


def baselines(m: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """Dự báo naive: cùng giờ hôm qua, tuần trước và trung bình cùng giờ 4 tuần trước."""
    return {
        "lag_24h": m.shift(24),
        "lag_168h": m.shift(168),
        "mean_4w_same_hour": sum(m.shift(168 * k) for k in range(1, 5)) / 4,
    }


def wape(actual: pd.DataFrame, pred: pd.DataFrame) -> tuple[float, float, int]:
    mask = pred.notna()
    a, p = actual.where(mask), pred.where(mask)
    err = (a - p).abs().to_numpy()
    n = int(mask.to_numpy().sum())
    return float(np.nansum(err) / np.nansum(a.to_numpy())), float(np.nansum(err) / n), n


def forecast_baselines(zone_hour: pd.DataFrame, windows: dict) -> pd.DataFrame:
    """WAPE từng baseline ở mức zone × giờ và toàn thành phố, cho từng cửa sổ đánh giá.

    `windows`: tên -> (start, end, danh sách zone). Chỉ dùng quá khứ của mỗi giờ.
    """
    rows = []
    for name, (start, end, zones) in windows.items():
        m = zone_matrix(zone_hour, start, end, zones)
        first = pd.Timestamp(start, tz=NY).tz_convert("UTC")
        for scope, frame in {"zone_hour": m, "city_hour": m.sum(axis=1).to_frame()}.items():
            for baseline, pred in baselines(frame).items():
                score, mae, n = wape(frame.loc[first:], pred.loc[first:])
                rows.append(
                    {
                        "window": name,
                        "start": str(start),
                        "end": str(end),
                        "zones": len(zones),
                        "scope": scope,
                        "baseline": baseline,
                        "wape": score,
                        "mae": mae,
                        "cells": n,
                        "trips": float(frame.loc[first:].to_numpy().sum()),
                    }
                )
    return pd.DataFrame(rows)
