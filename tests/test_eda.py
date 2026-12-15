from __future__ import annotations

from datetime import datetime

import numpy as np
import pandas as pd
import pytest
from test_cleaning import trip

from taxi.cleaning import load_rules
from taxi.eda import outliers, relations, scan, space, timeseries
from taxi.jobs.b1_silver import prepare
from taxi.schema import BASE_SCHEMA


@pytest.fixture(scope="module")
def frame(spark):
    rows = [
        trip("a"),
        trip("b", pickup=datetime(2023, 9, 1, 9, 30), trip_distance=150.0),
        trip("c", pickup=datetime(2023, 9, 2, 8, 0), fare_amount=-5.0, total_amount=-1.0),
        trip("d", pickup=datetime(2023, 8, 31, 23, 50), pu_location_id=132, do_location_id=161),
        trip("e", payment_type=2, tip_amount=0.0),
    ]
    full = [{f.name: r.get(f.name) for f in BASE_SCHEMA.fields} for r in rows]
    return prepare(spark.createDataFrame(full, BASE_SCHEMA), load_rules()).cache()


def test_distributions_bins_and_valid_counts(frame):
    dist = scan.distributions(frame).where("measure = 'trip_distance'").collect()
    by_bin = {(r.sign, r.bin): r for r in dist}
    # 2 dặm: log10(2) * 10 = 3.01 -> bin 3, biên [10^0.3, 10^0.4)
    two = by_bin[(1, 3)]
    assert two.n_all == 4 and two.lower <= 2.0 < two.upper
    big = by_bin[(1, 21)]
    assert big.n_all == 1 and big.n_valid == 0 and big["max"] == 150.0


def test_dq_hits_counts_checks_and_rules(frame):
    hits = {(r.kind, r.name): r["count"] for r in scan.dq_hits(frame).collect()}
    assert hits[("check", "rows")] == 5
    assert hits[("check", "distance_gt_100")] == 1
    assert hits[("check", "fare_negative")] == 1
    assert hits[("rule", "bad_distance")] == 1


def test_daily_and_zone_hour_keep_only_file_period(frame):
    days = {str(r.pickup_date): r for r in scan.daily(frame).collect()}
    # chuyến "d" đón 31/08 nằm ngoài tháng 2023-09 của file
    assert set(days) == {"2023-09-01", "2023-09-02"}
    assert days["2023-09-01"].trips == 3 and days["2023-09-01"].card_trips == 2
    zh = scan.zone_hour(frame).collect()
    assert sum(r.pickups for r in zh) == sum(r.trips for r in days.values())


def test_trip_type_and_fare_sums(frame):
    tips = scan.tips(frame, [161, 237]).collect()
    assert {r.trip_type for r in tips} == {"manhattan", "from_airport"}
    ols = scan.fare_ols(frame).collect()
    assert sum(r.n for r in ols) == 3


def test_fit_ols_recovers_coefficients():
    rng = np.random.default_rng(0)
    x1, x2 = rng.uniform(0.5, 10, 500), rng.uniform(3, 40, 500)
    y = 2.5 + 2.7 * x1 + 0.45 * x2 + rng.normal(0, 0.1, 500)
    sums = pd.Series(
        {
            "n": 500,
            "s_x1": x1.sum(),
            "s_x2": x2.sum(),
            "s_y": y.sum(),
            "s_x1x1": (x1 * x1).sum(),
            "s_x2x2": (x2 * x2).sum(),
            "s_x1x2": (x1 * x2).sum(),
            "s_x1y": (x1 * y).sum(),
            "s_x2y": (x2 * y).sum(),
            "s_yy": (y * y).sum(),
        }
    )
    fit = relations.fit_ols(sums)
    assert fit["per_mile"] == pytest.approx(2.7, abs=0.01)
    assert fit["per_minute"] == pytest.approx(0.45, abs=0.005)
    assert fit["sigma"] == pytest.approx(0.1, abs=0.01)
    assert fit["r2"] > 0.99


def test_log_fence_and_gini():
    lo, hi = outliers.log_fence(np.array([1.0, 10.0, 10.0, 100.0, 0.0]))
    assert (lo, hi) == pytest.approx((1.0, 100.0))
    assert space.gini(np.array([1, 1, 1, 1])) == pytest.approx(0.0)
    assert space.gini(np.array([0, 0, 0, 10])) == pytest.approx(0.75)


def test_same_weekday_z_uses_only_past_weeks():
    days = pd.date_range("2024-01-01", periods=70, freq="D")
    trips = pd.Series(100.0 + (np.arange(70) % 2), index=days)
    trips.iloc[-1] = 10.0
    z = timeseries.same_weekday_z(trips)
    assert z.z.iloc[:56].isna().all()
    assert z.z.iloc[-1] < -3


def test_forecast_baselines_perfect_on_weekly_series():
    hours = pd.date_range("2024-01-01", "2024-03-02", freq="h", tz="UTC", inclusive="left")
    pattern = (hours.day_of_week * 24 + hours.hour) % 7 + 1
    zh = pd.DataFrame({"hour_start": hours, "zone_id": 1, "pickups": pattern})
    out = timeseries.forecast_baselines(zh, {"w": ("2024-02-01", "2024-03-01", [1, 2])})
    scores = out.set_index(["scope", "baseline"]).wape
    assert scores["zone_hour", "lag_168h"] == pytest.approx(0.0)
    assert scores["zone_hour", "mean_4w_same_hour"] == pytest.approx(0.0)
    assert scores["zone_hour", "lag_24h"] > 0


def test_structural_breaks_removes_seasonality():
    days = pd.date_range("2023-01-01", "2025-12-31", freq="D")
    season = 1 + 0.2 * np.sin(2 * np.pi * days.day_of_year / 365)
    trips = 1000 * season * np.where(days >= "2025-01-05", 0.9, 1.0)
    frame = pd.DataFrame(
        {
            "trips": trips,
            "fare_sum": trips * 20,
            "n_fare": trips,
            "revenue": trips * 28,
            "miles": trips * 3,
            "minutes": trips * 15,
            "n_duration": trips,
        },
        index=days,
    )
    out = timeseries.structural_breaks(frame, {"cbd_fee": "2025-01-05"}).set_index("metric")
    assert out.loc["trips_per_day", "yoy_adjusted_change"] == pytest.approx(-0.1, abs=0.01)
    assert out.loc["avg_fare", "yoy_adjusted_change"] == pytest.approx(0.0)


def test_net_flow_and_clusters():
    hours = pd.date_range("2024-01-01", "2024-01-15", freq="h", tz="UTC", inclusive="left")
    rows = []
    for z in range(1, 7):
        morning = z <= 3
        for h in hours:
            local = h.tz_convert("America/New_York").hour
            busy = (local in (8, 9)) if morning else (local in (21, 22))
            rows.append(
                {"hour_start": h, "zone_id": z, "pickups": 50 if busy else 1, "dropoffs": 2}
            )
    zh = space.with_local_time(pd.DataFrame(rows))
    flow = space.net_flow(zh)
    row = flow.query("zone_id == 1 and day_type == 'weekday' and hour == 8").iloc[0]
    assert row.avg_net == pytest.approx(2 - 50)
    zy = pd.DataFrame(
        {"zone_id": range(1, 7), "borough": "Manhattan", "zone": "x", "area": "manhattan"}
    )
    clusters = space.zone_clusters(space.profile_168h(zh, min_trips=10), zy, k=2)
    labels = clusters.set_index("zone_id").cluster
    assert labels[1] == labels[2] == labels[3] != labels[4] == labels[5] == labels[6]


def test_drift_is_zero_for_identical_halves():
    dist = pd.DataFrame(
        {
            "measure": "fare_amount",
            "sign": 1,
            "lower": [1.0, 10.0, 1.0, 10.0],
            "n_all": [30, 70, 3, 7],
            "period": ["2023-08", "2023-08", "2024-01", "2024-01"],
        }
    )
    out = outliers.drift(dist).iloc[0]
    assert out.psi == pytest.approx(0.0) and out.ks == pytest.approx(0.0)
    shifted = dist.assign(n_all=[30, 70, 7, 3])
    assert outliers.drift(shifted).iloc[0].ks == pytest.approx(0.4)
