"""A5: phát hiện bất thường theo giờ và ngày, dùng tám tuần trước."""

import argparse
from datetime import date, timedelta

import pandas as pd
import pyarrow.dataset as ds

from taxi.es import NY, zones
from taxi.jobs.analytics_io import dataset, publish, save

POLICY = {
    date(2019, 2, 1): "congestion_surcharge",
    date(2022, 12, 19): "fare_increase",
    date(2025, 1, 5): "cbd_fee",
}


def scores(counts, start, grain):
    # Dịch theo tuần lịch để không lấy chính điểm đang xét.
    history = pd.concat(
        [counts.shift(freq=pd.Timedelta(weeks=i)).reindex(counts.index) for i in range(1, 9)],
        keys=range(8),
    )
    groups = history.groupby(level=1)
    mean, std = groups.mean(), groups.std()
    z = ((counts - mean) / std.where(std > 0)).where(groups.count() == 8)
    flags = z.loc[start:].where(z.abs() >= 3).stack().dropna().rename("z_score").to_frame()
    for name, values in [("pickups", counts), ("expected", mean), ("stddev", std)]:
        flags[name] = values.stack().reindex(flags.index)
    return flags.reset_index().assign(grain=grain)


def detect(hourly, start, end, zone_ids, holidays, weather):
    lo = pd.Timestamp(start) - pd.Timedelta(weeks=8)
    times = pd.date_range(lo, end, inclusive="left", freq="h", tz=NY)
    # Spark ghi timestamp vật lý theo UTC; X1 dùng giờ địa phương.
    hourly = hourly.copy()
    hourly["window_start"] = pd.to_datetime(hourly.window_start, utc=True).dt.tz_convert(NY)
    observed = hourly.groupby("window_start").pickups.sum().reindex(times)
    covered = observed.notna()
    if not covered.all():
        print(f"Bỏ {(~covered).sum()} giờ không có dữ liệu toàn thành phố trong {lo} → {end}.")
    wide = (
        hourly.pivot_table(index="window_start", columns="zone_id", values="pickups", aggfunc="sum")
        .reindex(index=times, columns=zone_ids)
        .fillna(0)
        .where(covered, axis=0)
    )
    wide[0] = wide.sum(axis=1, min_count=1)
    # Ngày thiếu ít nhất một giờ được loại khỏi z-score ngày.
    complete_days = covered.resample("D").min()
    complete_days.index = complete_days.index.tz_localize(None)
    wide.index = wide.index.tz_localize(None).rename("window_start")
    wide.columns.name = "zone_id"
    daily = wide.resample("D").sum(min_count=1).where(complete_days, axis=0)
    # Giờ lặp khi đổi DST không có một giá trị so sánh duy nhất.
    hours = wide.loc[~wide.index.duplicated(keep=False)]
    events = pd.concat(
        [scores(hours, str(start), "1h"), scores(daily, str(start), "1d")], ignore_index=True
    )
    events["scope"] = events.zone_id.map(lambda z: "city" if z == 0 else "zone")
    bad = weather.loc[
        (weather.precipitation >= 5)
        | (weather.snowfall > 0)
        | (weather.wind_speed_10m >= 50)
        | (weather.weather_code >= 95),
        "time",
    ]
    bad_hours, bad_days = set(bad), set(bad.dt.date)
    reasons = []
    for row in events.itertuples():
        day = row.window_start.date()
        tags = [holidays.get(day), POLICY.get(day)]
        severe = day in bad_days if row.grain == "1d" else row.window_start in bad_hours
        if severe:
            tags.append("severe_weather")
        reasons.append(", ".join(filter(None, tags)) or "unexplained")
    events["reason"] = reasons
    events["window_start"] = events.window_start.dt.tz_localize(NY)
    return events


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    parser.add_argument("--publish", action="store_true")
    args = parser.parse_args()
    source = dataset("gold/zone_hourly_demand")
    weather = dataset("reference/weather_hourly").to_table().to_pandas()
    holidays = dataset("reference/holidays").to_table().to_pandas()
    names = holidays.groupby("date").holiday.agg(", ".join).to_dict()
    ids = sorted(set(zones()) - {264, 265})
    chunks = []
    start = args.start
    while start < args.end:
        end = min(start + timedelta(days=28), args.end)
        bounds = [
            pd.Timestamp(d, tz=NY).tz_convert("UTC") for d in (start - timedelta(weeks=8), end)
        ]
        if source.schema.field("window_start").type.tz is None:
            bounds = [d.tz_localize(None) for d in bounds]
        col = ds.field("window_start")
        hourly = source.to_table(
            columns=["zone_id", "window_start", "pickups"],
            filter=(col >= bounds[0]) & (col < bounds[1]),
        ).to_pandas()
        chunks.append(detect(hourly, start, end, ids, names, weather))
        start = end
    events = pd.concat(chunks, ignore_index=True)
    save("a5_anomalies", events)
    unknown = events.loc[(events.reason == "unexplained") & (events.grain == "1d")]
    save("a5_unexplained_days", unknown)
    print("events", len(events), "unexplained daily events", len(unknown))
    if args.publish:
        publish("events", {"a5_anomalies": events})


if __name__ == "__main__":
    main()
