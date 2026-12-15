"""A9: thu nhập tài xế ($/phút có khách) theo zone đón × giờ × loại ngày + khoảng tin cậy.

Cùng định nghĩa với gold `earnings_zone_hour`: (fare + tip) / phút có khách trên dòng
is_valid_fare & is_valid_duration, cửa sổ `--weeks` tuần trước `--cutoff`. Bootstrap theo khối
ngày (chuyến cùng ngày tương quan): rút lại các ngày có hoàn lại `--samples` lần, lấy phân vị
2.5% / 97.5% của tỉ số tổng. Giới hạn: chưa tính thời gian chờ khách / xếp hàng sân bay; tip chỉ
ghi nhận khi trả thẻ.

Chạy: `python -m taxi.jobs.a9_earnings [--cutoff 2023-09-01] [--publish]`.
"""

from __future__ import annotations

import argparse
from datetime import date, timedelta

import numpy as np
import pandas as pd
import pyarrow.dataset as ds

from project_config import SIM_START
from taxi.es import zones
from taxi.jobs.analytics_io import dataset, publish, save
from taxi.storage import SILVER_TRIPS

MIN_TRIPS = 30  # ít hơn thì khoảng tin cậy không đáng tin, đánh dấu `reliable = False`
COLUMNS = [
    "pickup_date",
    "pickup_hour",
    "pu_location_id",
    "is_valid_fare",
    "is_valid_duration",
    "fare_amount",
    "tip_amount",
    "trip_duration_min",
]


def daily_sums(frame: pd.DataFrame) -> pd.DataFrame:
    """Tổng thu nhập và phút có khách theo (zone, giờ, loại ngày, ngày) cho một lô chuyến."""
    ok = frame.is_valid_fare & frame.is_valid_duration & (frame.trip_duration_min > 0)
    rows = frame.loc[ok]
    day = pd.to_datetime(rows.pickup_date)
    parts = pd.DataFrame(
        {
            "zone_id": rows.pu_location_id.astype(int),
            "hour": rows.pickup_hour.astype(int),
            "day_type": np.where(day.dt.day_of_week >= 5, "weekend", "weekday"),
            "day": rows.pickup_date,
            "trips": 1,
            "earn": rows.fare_amount + rows.tip_amount.fillna(0.0),
            "minutes": rows.trip_duration_min,
        }
    )
    return parts.groupby(["zone_id", "hour", "day_type", "day"]).sum()


def bootstrap_ci(
    earn: np.ndarray, minutes: np.ndarray, samples: int, rng: np.random.Generator
) -> tuple[float, float]:
    """Khoảng 95% của sum(earn)/sum(minutes) khi rút lại các ngày có hoàn lại."""
    idx = rng.integers(0, len(earn), size=(samples, len(earn)))
    ratios = earn[idx].sum(axis=1) / minutes[idx].sum(axis=1)
    low, high = np.percentile(ratios, [2.5, 97.5])
    return float(low), float(high)


def summarise(daily: pd.DataFrame, samples: int, seed: int = 0) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    out = []
    for (zone, hour, day_type), cell in daily.groupby(level=["zone_id", "hour", "day_type"]):
        earn, minutes = cell.earn.to_numpy(float), cell.minutes.to_numpy(float)
        trips = int(cell.trips.sum())
        low, high = bootstrap_ci(earn, minutes, samples, rng)
        out.append(
            {
                "zone_id": zone,
                "hour": hour,
                "day_type": day_type,
                "trips": trips,
                "days": len(cell),
                "earn_per_min": round(earn.sum() / minutes.sum(), 4),
                "ci_low": round(low, 4),
                "ci_high": round(high, 4),
                "reliable": trips >= MIN_TRIPS and len(cell) >= 5,
            }
        )
    return pd.DataFrame(out)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--cutoff", type=date.fromisoformat, default=date.fromisoformat(SIM_START))
    parser.add_argument("--weeks", type=int, default=8)
    parser.add_argument("--samples", type=int, default=500)
    parser.add_argument("--publish", action="store_true")
    args = parser.parse_args()
    start = args.cutoff - timedelta(weeks=args.weeks)
    day = ds.field("pickup_date")
    batches = dataset(SILVER_TRIPS).to_batches(
        columns=COLUMNS,
        filter=(day >= start) & (day < args.cutoff),
        batch_size=262144,
        batch_readahead=1,
        fragment_readahead=1,
    )
    total = None
    for batch in batches:
        if batch.num_rows:
            part = daily_sums(batch.to_pandas())
            total = part if total is None else total.add(part, fill_value=0)
    if total is None:
        raise ValueError("Cửa sổ không có chuyến hợp lệ")
    table = summarise(total, args.samples)
    lookup = zones()
    table["borough"] = table.zone_id.map(lambda z: lookup.get(z, ("Unknown", ""))[0])
    table["zone_name"] = table.zone_id.map(lambda z: lookup.get(z, ("", "Unknown"))[1])
    table["window_start"], table["window_end"] = start.isoformat(), args.cutoff.isoformat()
    save("a9_earnings_ci", table)
    print("a9_earnings_ci", len(table), "ô, tin cậy:", int(table.reliable.sum()))
    if args.publish:
        publish("analytics-earnings", {"a9_earnings_ci": table})


if __name__ == "__main__":
    main()
