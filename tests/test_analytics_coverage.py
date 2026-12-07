from datetime import date

import pandas as pd

from taxi.es import NY
from taxi.jobs.a5_anomalies import detect


def test_missing_city_hour_does_not_create_a_false_daily_anomaly():
    start, end = date(2023, 8, 28), date(2023, 8, 30)
    times = pd.date_range("2023-07-03", end, inclusive="left", freq="h", tz=NY)
    frame = pd.DataFrame(
        {"window_start": times, "zone_id": 1, "pickups": (times.hour + times.day % 4 + 30)}
    )
    missing = pd.Timestamp("2023-08-28 02:00", tz=NY)
    frame = frame.loc[frame.window_start != missing]
    frame.loc[frame.window_start == pd.Timestamp("2023-08-29 01:00", tz=NY), "pickups"] = 300
    weather = pd.DataFrame(
        {
            "time": pd.to_datetime([]),
            "precipitation": [],
            "snowfall": [],
            "wind_speed_10m": [],
            "weather_code": [],
        }
    )
    events = detect(frame, start, end, [1], {}, weather)
    assert not events.empty
    assert not (events.window_start == missing).any()
    assert not ((events.grain == "1d") & (events.window_start.dt.date == missing.date())).any()
