from datetime import datetime, timedelta

import pandas as pd

from taxi.jobs import ml_tune_weekly as weekly


def test_weekly_features_use_past_and_require_hour_coverage(monkeypatch):
    start = datetime(2023, 1, 2)
    end = start + timedelta(hours=4)
    begin = start - timedelta(weeks=8)
    stamps = pd.date_range(begin, end, freq="h", inclusive="left")
    series = pd.DataFrame({"hour": stamps, "zone_id": 1, "pickups": 5.0})
    target = start + timedelta(hours=2)
    unavailable = start + timedelta(hours=3) - timedelta(weeks=1)
    series = series.loc[series.hour.ne(unavailable)]
    series.loc[series.hour.eq(target), "pickups"] = 999.0
    for week in range(1, 9):
        series.loc[series.hour.eq(target - timedelta(weeks=week)), "pickups"] = week

    def gold_hourly(lo, hi):
        assert (lo, hi) == (begin, end)
        return series

    monkeypatch.setattr(weekly, "gold_hourly", gold_hourly)
    data = weekly.weekly_table(start, end, [1, 2]).to_pylist()
    assert [row["target_hour"] for row in data] == [2, 2]
    assert [row["zone_id"] for row in data] == [1, 2]
    assert [row["actual"] for row in data] == [999, 0]
    assert [row["baseline"] for row in data] == [2.5, 0]
    assert [row["median_8w"] for row in data] == [4.5, 0]
