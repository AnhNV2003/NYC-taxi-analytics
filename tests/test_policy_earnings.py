from datetime import date, timedelta

import numpy as np
import pandas as pd
import pytest

from taxi.jobs.a7_policy import CBD_ZONES, POLICIES, analyse, weekly_metrics, weekly_sums
from taxi.jobs.a9_earnings import bootstrap_ci, daily_sums, summarise

MANHATTAN = {4, 13, 161, 236}


def trips(day: date, pu: int, do: int, n: int, fare: float = 10.0) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "pickup_date": [day] * n,
            "pu_location_id": [pu] * n,
            "do_location_id": [do] * n,
            "is_valid_demand": True,
            "is_valid_fare": True,
            "is_valid_duration": True,
            "fare_amount": fare,
            "trip_distance": 2.0,
            "trip_duration_min": 12.0,
        }
    )


def synthetic(policy, effect: float) -> pd.DataFrame:
    """Hai nhóm cùng xu hướng; nhóm xử lý giảm `effect` (tỉ lệ) sau ngày hiệu lực."""
    frames = []
    for week in range(-10, 10):
        day = policy.effective + timedelta(weeks=week)
        base = 100 + 2 * week
        treated = round(base * (1 - effect)) if week >= 0 else base
        frames += [trips(day, 161, 236, treated), trips(day, 1, 132, base)]
    return pd.concat(frames, ignore_index=True)


def test_did_recovers_drop_and_parallel_trends():
    policy = POLICIES["congestion_2019"]
    weekly = weekly_metrics(weekly_sums(synthetic(policy, 0.2), policy, MANHATTAN))
    rows = {r["metric"]: r for r in analyse(policy, weekly)}
    assert rows["trips"]["status"] == "ok"
    assert rows["trips"]["effect_pct"] == pytest.approx(-20, abs=1.5)
    assert rows["trips"]["parallel_trends"] is True
    assert rows["avg_fare"]["did"] == pytest.approx(0, abs=1e-9)


def test_groups_follow_policy_definition():
    policy = POLICIES["cbd_2025"]
    day = policy.effective
    frame = pd.concat([trips(day, 161, 236, 1), trips(day, 236, 1, 1), trips(day, 264, 161, 1)])
    sums = weekly_sums(frame.reset_index(drop=True), policy, MANHATTAN)
    assert 161 in CBD_ZONES and 236 not in CBD_ZONES
    # zone không rõ (264) bị bỏ
    assert sums.trips.to_dict() == {("control", 0): 1, ("treated", 0): 1}


def test_missing_post_period_is_insufficient_data():
    policy = POLICIES["cbd_2025"]
    frame = synthetic(policy, 0.1)
    frame = frame[pd.to_datetime(frame.pickup_date) < pd.Timestamp(policy.effective)]
    weekly = weekly_metrics(weekly_sums(frame, policy, MANHATTAN))
    assert [r["status"] for r in analyse(policy, weekly)] == ["insufficient_data"]


def test_bootstrap_ci_contains_ratio_and_narrows_with_more_days():
    rng = np.random.default_rng(1)
    earn = rng.normal(100, 10, 60)
    minutes = np.full(60, 50.0)
    low, high = bootstrap_ci(earn, minutes, 500, rng)
    assert low < earn.sum() / minutes.sum() < high
    low_s, high_s = bootstrap_ci(earn[:6], minutes[:6], 500, rng)
    assert high_s - low_s > high - low


def test_earnings_cells_match_gold_definition():
    frame = pd.DataFrame(
        {
            "pickup_date": [
                date(2023, 8, 7),
                date(2023, 8, 7),
                date(2023, 8, 12),
                date(2023, 8, 7),
            ],
            "pickup_hour": [8, 8, 8, 8],
            "pu_location_id": [161, 161, 161, 161],
            "is_valid_fare": [True, True, True, False],
            "is_valid_duration": [True, True, True, True],
            "fare_amount": [10.0, 20.0, 30.0, 99.0],
            "tip_amount": [2.0, None, 0.0, 0.0],
            "trip_duration_min": [10.0, 20.0, 15.0, 5.0],
        }
    )
    table = summarise(daily_sums(frame), samples=50).set_index("day_type")
    assert table.loc["weekday", "earn_per_min"] == pytest.approx(32 / 30, abs=1e-4)
    assert table.loc["weekday", "trips"] == 2 and not table.loc["weekday", "reliable"]
    assert table.loc["weekend", "earn_per_min"] == pytest.approx(2.0)
