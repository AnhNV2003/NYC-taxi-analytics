"""E2–E5, bước 2: đọc bảng tháng của `taxi.eda.scan`, ghi các view EDA nhỏ vào `gold/eda/*`.

Chạy bằng pandas trên dữ liệu đã tổng hợp (vài chục triệu dòng nhỏ), không cần Spark.
"""

from __future__ import annotations

import argparse

import pandas as pd
import pyarrow.dataset as ds

from taxi.eda import outliers, relations, space, timeseries
from taxi.es import zones
from taxi.jobs.analytics_io import dataset, publish, save
from taxi.storage import GOLD, key, object_store

NY = "America/New_York"
# Cửa sổ chấm baseline A2: (bắt đầu, kết thúc, cách chọn zone)
WINDOWS = {
    "v1_top60_2024": ("2024-02-01", "2025-01-01", "top60_2024"),
    "a2_selection": ("2022-12-01", "2023-06-01", "all"),
    "a2_validation": ("2023-06-01", "2023-09-01", "all"),
}
DAILY_COLUMNS = [
    "pickup_date",
    "trips",
    "rows",
    "n_fare",
    "revenue",
    "fare_sum",
    "n_duration",
    "miles",
    "minutes",
    "card_trips",
    "unknown_payment_trips",
    "airport_pickups",
]
RECENT = ("2024-01-01", "2026-01-01")
# View nhỏ đưa lên Elasticsearch (alias `eda`)
PUBLISHED = (
    "thresholds",
    "error_clusters",
    "drift",
    "correlations",
    "fare_model",
    "fare_residuals",
    "total_consistency",
    "tip_drivers",
    "yearly",
    "seasonality",
    "anomalous_days",
    "structural_breaks",
    "autocorrelation",
    "forecast_baseline",
    "zone_year",
    "zone_area",
    "zone_concentration",
    "zone_net_flow",
    "zone_clusters",
)


def monthly(name: str, columns: list[str] | None = None) -> pd.DataFrame:
    """Đọc mọi partition `period=YYYY-MM` của một bảng do scan ghi."""
    source = ds.dataset(
        key(GOLD, "eda", name), filesystem=object_store(), format="parquet", partitioning="hive"
    )
    return source.to_table(columns=columns).to_pandas()


def window_zones(spec: str, zone_hour: pd.DataFrame, ids: list[int]) -> list[int]:
    if spec == "all":
        return ids
    year = int(spec[-4:])
    part = zone_hour.loc[(zone_hour.year == year) & zone_hour.zone_id.isin(ids)]
    return part.groupby("zone_id").pickups.sum().nlargest(60).index.tolist()


def e2(views: dict, sample: pd.DataFrame) -> None:
    monthly_dist = monthly("distributions")
    dist = outliers.histogram(monthly_dist)
    hits = monthly("dq_hits")
    views["thresholds"] = outliers.thresholds(sample, dist, hits)
    views["error_clusters"] = outliers.error_clusters(hits)
    views["distribution_totals"] = dist
    views["drift"] = outliers.drift(monthly_dist)


def e3(views: dict, sample: pd.DataFrame) -> None:
    views["correlations"] = relations.correlations(sample)
    models = relations.fare_models(monthly("fare_ols"))
    views["fare_model"] = models
    post = models.loc[
        (models.scope == "period")
        & (models.fare_period == "post_2022_12")
        & (models.ratecode_id == 1)
    ].iloc[0]
    views["fare_residuals"] = relations.residual_outliers(sample, post)
    views["total_consistency"] = relations.total_consistency(monthly("total_check"))
    views["tip_drivers"] = relations.tip_drivers(monthly("tips"), sample)


def e4_e5(views: dict, recent: tuple[str, str]) -> None:
    lookup = zones()
    ids = sorted(z for z in lookup if z not in (264, 265))
    days = timeseries.daily_series(monthly("daily", DAILY_COLUMNS))
    views["yearly"] = timeseries.yearly(days)
    zh = space.with_local_time(
        monthly("zone_hour", ["hour_start", "zone_id", "pickups", "dropoffs"])
    )
    city = timeseries.city_hourly(zh)
    views["seasonality"] = timeseries.seasonality(city)
    holidays = dataset("reference/holidays").to_table().to_pandas()
    weather = dataset("reference/weather_hourly").to_table().to_pandas()
    views["anomalous_days"] = timeseries.anomalous_days(days, holidays, weather)
    views["structural_breaks"] = timeseries.structural_breaks(days)

    windows = {n: (s, e, window_zones(z, zh, ids)) for n, (s, e, z) in WINDOWS.items()}
    # WAPE của trung bình 4 tuần theo từng năm, mọi zone: dự báo khó đến đâu qua thời gian
    for year in sorted(zh.year.unique()):
        start = "2016-02-01" if year == 2016 else f"{year}-01-01"
        end = min(f"{year + 1}-01-01", str(days.index.max().date() + pd.Timedelta(days=1)))
        windows[f"year_{year}"] = (start, end, ids)
    views["forecast_baseline"] = timeseries.forecast_baselines(zh, windows)
    top = windows["v1_top60_2024"][2]
    matrix = timeseries.zone_matrix(zh, "2024-01-01", "2025-01-01", top)
    views["autocorrelation"] = timeseries.autocorrelation(
        city.loc["2024-01-01":"2024-12-31"], matrix
    )

    od = monthly("od")
    zy = space.zone_year(zh, od, lookup)
    views["zone_year"] = zy
    views["zone_area"] = space.area_year(zy)
    views["zone_lorenz"], views["zone_concentration"] = space.concentration(zy, ids)
    views["zone_recovery"] = space.recovery(zy)
    views["od_matrix"] = space.od_matrix(od)
    window = zh.loc[(zh.date >= recent[0]) & (zh.date < recent[1])]
    views["zone_net_flow"] = space.net_flow(window)
    real = window.loc[window.zone_id.isin(ids)]
    views["zone_clusters"] = space.zone_clusters(space.profile_168h(real), zy)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--publish", action="store_true")
    # Khoảng ngày cho dòng xe ròng và phân cụm zone
    parser.add_argument("--recent", nargs=2, default=RECENT, metavar=("START", "END"))
    args = parser.parse_args()
    views: dict[str, pd.DataFrame] = {}
    sample = monthly("sample")
    sample["pickup_datetime"] = sample.pickup_datetime.dt.tz_convert(NY)
    e2(views, sample)
    e3(views, sample)
    del sample
    e4_e5(views, tuple(args.recent))
    for name, frame in views.items():
        save(f"eda/{name}", frame)
        print(f"eda/{name}: {len(frame):,} dòng", flush=True)
    if args.publish:
        publish("eda", {name: views[name] for name in PUBLISHED})


if __name__ == "__main__":
    main()
