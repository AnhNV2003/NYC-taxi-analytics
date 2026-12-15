from __future__ import annotations

from datetime import date, datetime

import pytest
from pyspark.sql import functions as F
from test_cleaning import trip

from taxi.cleaning import load_rules
from taxi.jobs.b1_silver import process_frame, with_period
from taxi.jobs.b3_gold import avg_fare_if, build_views, hourly_grid, iso_ny, parse_cutoff
from taxi.jobs.b5_enrich import WEATHER, Reference
from taxi.schema import BASE_SCHEMA

CUTOFF = datetime(2023, 9, 1)


@pytest.fixture(scope="module")
def zones(spark):
    rows = [(161, "Manhattan", "Midtown Center"), (237, "Manhattan", "Upper East Side South")]
    return spark.createDataFrame(rows, "zone_id int, borough string, zone_name string")


@pytest.fixture(scope="module")
def silver(spark):
    rows = [
        trip("a", pickup=datetime(2023, 8, 28, 8, 5)),  # thứ Hai 8h
        trip("b", pickup=datetime(2023, 8, 28, 8, 40), tip_amount=0.0, payment_type=2),
        trip("dup", pickup=datetime(2023, 8, 28, 8, 5)),  # trùng a: không đếm
        trip("bad_fare", pickup=datetime(2023, 8, 28, 8, 10), fare_amount=2000.0),
        trip("unk", pickup=datetime(2023, 8, 28, 8, 15), pu_location_id=264),
        trip("after", pickup=datetime(2023, 9, 1, 0, 30), source_period="2023-08"),
        trip("jul", pickup=datetime(2023, 7, 3, 12, 0), source_period="2023-07"),
    ]
    full = [{f.name: r.get(f.name) for f in BASE_SCHEMA.fields} for r in rows]
    clean, _ = process_frame(spark.createDataFrame(full, BASE_SCHEMA), load_rules())
    return with_period(clean, "2023-08", "r1")


@pytest.fixture(scope="module")
def views(silver, zones):
    return {name: build() for name, build in build_views(silver, zones, CUTOFF, weeks=1).items()}


@pytest.fixture(scope="module")
def ref(spark):
    weather = spark.createDataFrame(
        [
            (datetime(2023, 8, 28, 8), 22.5, 1.5, 1.5, 0.0, 10.0, 61),
            (datetime(2023, 8, 28, 9), 25.5, 0.5, 0.5, 0.0, 30.0, 3),
        ],
        "time timestamp_ntz, " + ", ".join(f"{c} {'int' if c == 'weather_code' else 'double'}"
                                           for c in WEATHER),
    )  # fmt: skip
    holidays = spark.createDataFrame(
        [(date(2023, 8, 28), "Test Day", False), (date(2023, 8, 28), "Other Day", True)],
        "date date, holiday string, is_observed boolean",
    )
    zone_attrs = spark.createDataFrame(
        [(161, "Yellow Zone", 40.758, -73.977)],
        "zone_id int, service_zone string, zone_lat double, zone_lon double",
    )
    return Reference(weather=weather, holidays=holidays, zones=zone_attrs)


@pytest.fixture(scope="module")
def enriched(silver, zones, ref):
    built = build_views(silver, zones, CUTOFF, weeks=1, ref=ref)
    return {name: built[name]() for name in ("zone_hourly_demand", "daily_kpi")}


def test_enrichment_keeps_rows_and_adds_context(views, enriched):
    for name in enriched:
        assert enriched[name].count() == views[name].count()
        assert enriched[name].columns[: len(views[name].columns)] == views[name].columns
    rows = {(r.zone_id, r.window_start): r for r in enriched["zone_hourly_demand"].collect()}
    hit = rows[(161, datetime(2023, 8, 28, 8))]
    assert (hit.service_zone, hit.zone_lat) == ("Yellow Zone", 40.758)
    assert (hit.temperature_2m, hit.precipitation, hit.weather_code) == (22.5, 1.5, 61)
    assert (hit.holiday, hit.is_holiday) == ("Other Day, Test Day", True)
    miss = rows[(237, datetime(2023, 8, 28, 8))]  # zone không có thuộc tính: vẫn giữ dòng
    assert miss.service_zone is None and miss.temperature_2m == 22.5
    jul = next(r for (z, w), r in rows.items() if w.month == 7)
    assert jul.is_holiday is False and jul.holiday is None and jul.temperature_2m is None
    day = {r.date: r for r in enriched["daily_kpi"].collect()}[date(2023, 8, 28)]
    assert day.trips == 4 and day.is_holiday
    assert day.temperature_mean == 24.0 and day.precipitation_sum == 2.0
    assert day.wind_speed_max == 30.0


def test_zone_hourly_demand(views):
    rows = {(r.zone_id, r.window_start): r for r in views["zone_hourly_demand"].collect()}
    pick = rows[(161, datetime(2023, 8, 28, 8, 0))]
    # a, b, bad_fare đếm nhu cầu; dup không; unk (264) bị loại; after >= cutoff bị loại
    assert pick.pickups == 3 and pick.zone_name == "Midtown Center"
    assert pick.window_end == datetime(2023, 8, 28, 9, 0)
    assert pick.revenue == pytest.approx(19.61 + 17.61)  # chỉ is_valid_fare: a, b
    assert pick.avg_fare == pytest.approx(13.61)
    assert rows[(237, datetime(2023, 8, 28, 8, 0))].dropoffs == 4  # a, b, bad_fare, unk
    assert all(z != 264 for z, _ in rows)
    total = sum(r.pickups for r in rows.values())
    assert total == 4  # + jul


def test_daily_and_monthly_kpi(views):
    day = {r.date.isoformat(): r for r in views["daily_kpi"].collect()}["2023-08-28"]
    assert day.trips == 4  # a, b, bad_fare, unk
    assert day.card_share == pytest.approx(0.75)
    assert day.tip_pct == pytest.approx(2.0 / 13.61, rel=1e-3)  # chỉ chuyến thẻ hợp lệ: a, unk
    month = {r.month.isoformat(): r for r in views["monthly_trend"].collect()}
    assert month["2023-08-01"].trips == 4 and month["2023-07-01"].trips == 1


def test_baseline_uses_full_grid(spark, silver, zones, views):
    grid = hourly_grid(silver, zones, datetime(2023, 8, 25), CUTOFF)
    assert grid.count() == 2 * 7 * 24
    base = {(r.zone_id, r.day_of_week, r.hour): r for r in views["zone_hour_baseline"].collect()}
    assert len(base) == 2 * 7 * 24
    mon8 = base[(161, 1, 8)]
    assert mon8.mean_pickups == 3.0 and mon8.std_pickups == 0.0 and mon8.n_hours == 1
    assert base[(161, 2, 8)].mean_pickups == 0.0
    profile = views["zone_profile_168h"].where("zone_id = 161").collect()
    assert sum(r.share for r in profile) == pytest.approx(1.0)


def test_net_flow_and_earnings(views):
    flow = {(r.zone_id, r.hour, r.day_type): r for r in views["zone_net_flow"].collect()}
    # 5 ngày thường trong tuần [08-25, 09-01): 3 pickup ở 161 lúc 8h
    assert flow[(161, 8, "weekday")].avg_pickups == pytest.approx(3 / 5)
    assert flow[(237, 8, "weekday")].avg_net_flow == pytest.approx(4 / 5)
    earn = {(r.zone_id, r.hour, r.day_type): r for r in views["earnings_zone_hour"].collect()}
    e = earn[(161, 8, "weekday")]
    assert e.trips == 2 and e.card_share == 0.5
    assert e.earn_per_min == pytest.approx((15.61 + 13.61) / 24, abs=1e-4)
    assert e.earn_per_min_card == pytest.approx(15.61 / 12, abs=1e-4)


def test_dq_monthly(views):
    rows = {(r.month.isoformat(), r.flag): r for r in views["dq_monthly"].collect()}
    dup = rows[("2023-08-01", "duplicate")]
    assert dup.rows == 1 and dup.total_rows == 7 and dup.source == "test"


def test_od_daily(views):
    od = views["od_daily"].where("date = '2023-08-28'").collect()
    assert [(r.pu_zone_id, r.do_zone_id, r.trips) for r in od] == [(161, 237, 3)]


def test_cutoff_helpers():
    assert parse_cutoff("2023-09-01T04:00:00+00:00") == CUTOFF
    assert iso_ny(CUTOFF) == "2023-09-01T00:00:00-04:00"
    assert iso_ny(datetime(2023, 1, 1)) == "2023-01-01T00:00:00-05:00"


def test_avg_fare_rounds_half_cent_across_partitions(spark):
    fares = spark.createDataFrame([(16.15,), (16.8,)], "fare_amount double")
    for partitions in (1, 2):
        actual = fares.repartition(partitions).agg(avg_fare_if(F.lit(True))).first()[0]
        assert actual == 16.48
