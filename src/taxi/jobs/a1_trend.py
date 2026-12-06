"""A1: KPI, mùa vụ và mức tập trung của thị trường taxi."""

import argparse
from datetime import date

import pandas as pd
import pyarrow.dataset as ds

from taxi.es import zones
from taxi.jobs.analytics_io import dataset, publish, save
from taxi.storage import SILVER_TRIPS

COLUMNS = [
    "pickup_date",
    "pickup_hour",
    "pu_location_id",
    "vendor_name",
    "is_valid_demand",
    "is_valid_fare",
    "is_valid_duration",
    "fare_amount",
    "total_amount",
    "trip_distance",
    "trip_duration_min",
]


def partial(frame):
    date_col = pd.to_datetime(frame.pickup_date)
    frame = frame.assign(
        month=date_col.dt.to_period("M").dt.to_timestamp(),
        weekday=date_col.dt.day_of_week + 1,
        season_month=date_col.dt.month,
    )
    fare, duration = frame.is_valid_fare, frame.is_valid_duration
    sums = pd.DataFrame(
        {
            "month": frame.month,
            "trips": frame.is_valid_demand,
            "n_fare": fare,
            "n_duration": duration,
            "revenue": frame.total_amount.where(fare),
            "fare": frame.fare_amount.where(fare),
            "miles": frame.trip_distance.where(duration),
            "minutes": frame.trip_duration_min.where(duration),
        }
    )
    demand = frame.loc[frame.is_valid_demand]
    return {
        "kpi": sums.groupby("month").sum(),
        "season": demand.groupby(["season_month", "weekday", "pickup_hour"]).size(),
        "zones": demand.groupby("pu_location_id").size(),
        "vendors": demand.vendor_name.fillna("Unknown").value_counts(),
    }


def kpis(sums):
    fare = sums.n_fare.replace(0, float("nan"))
    duration = sums.n_duration.replace(0, float("nan"))
    return sums.assign(
        avg_total=sums.revenue / fare,
        avg_fare=sums.fare / fare,
        avg_distance=sums.miles / duration,
        avg_duration_min=sums.minutes / duration,
        avg_speed_mph=60 * sums.miles / sums.minutes.replace(0, float("nan")),
    ).drop(columns=["n_fare", "n_duration", "miles", "minutes", "fare"])


def build(batches, start, end, lookup):
    totals = {}
    for frame in batches:
        for name, part in partial(frame).items():
            totals[name] = totals[name].add(part, fill_value=0) if name in totals else part
    if not totals or totals["kpi"].empty:
        raise ValueError("Khoảng thời gian không có chuyến")
    sums = totals["kpi"]
    month = kpis(sums)
    month["breakpoint"] = month.index.map(
        {pd.Timestamp("2020-03-01"): "COVID-19", pd.Timestamp("2022-12-01"): "fare_increase"}
    )
    yearly = kpis(sums.groupby(sums.index.year.rename("year")).sum())
    zone = totals["zones"].reindex(sorted(set(lookup) | set(totals["zones"].index)), fill_value=0)
    zone = zone.rename_axis("zone_id").rename("trips").reset_index()
    zone = zone.sort_values(["trips", "zone_id"])
    zone["rank"] = zone.trips.rank(method="min", ascending=False).astype(int)
    zone["zone_fraction"] = pd.RangeIndex(1, len(zone) + 1) / len(zone)
    zone["lorenz_share"] = zone.trips.cumsum() / zone.trips.sum()
    zone["area"] = [
        (
            "airport"
            if z in (1, 132, 138)
            else "unknown"
            if z not in lookup or z in (264, 265)
            else "Manhattan"
            if lookup[z][0] == "Manhattan"
            else "outer_boroughs"
        )
        for z in zone.zone_id
    ]
    area = zone.groupby("area").trips.sum()
    vendor = totals["vendors"].rename_axis("vendor").rename("trips")
    season = totals["season"].rename("trips").reset_index()
    days = pd.date_range(start, end, inclusive="left")
    counts = pd.Series(1, index=days).groupby([days.month, days.day_of_week + 1]).sum()
    season["avg_pickups"] = season.trips / [
        counts[m, w] for m, w in zip(season.season_month, season.weekday, strict=True)
    ]
    return {
        "a1_monthly": month.reset_index(),
        "a1_yearly": yearly.reset_index(),
        "a1_seasonality": season,
        "a1_zones": zone,
        "a1_area": area.to_frame().assign(share=area / area.sum()).reset_index(),
        "a1_vendor": vendor.to_frame().assign(share=vendor / vendor.sum()).reset_index(),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", required=True, type=date.fromisoformat)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    parser.add_argument("--publish", action="store_true")
    args = parser.parse_args()
    day = ds.field("pickup_date")
    batches = dataset(SILVER_TRIPS).to_batches(
        columns=COLUMNS,
        filter=(day >= args.start) & (day < args.end),
        batch_size=65536,
        batch_readahead=1,
        fragment_readahead=1,
    )
    views = build((b.to_pandas() for b in batches if b.num_rows), args.start, args.end, zones())
    for name, frame in views.items():
        save(name, frame)
        print(name, len(frame))
    if args.publish:
        publish("analytics-trend", views)


if __name__ == "__main__":
    main()
