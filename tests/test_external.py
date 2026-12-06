from __future__ import annotations

from datetime import date, datetime

import pytest

from taxi.jobs.x1_external import federal_holidays, holiday_rows, observed, weather_table
from taxi.jobs.x2_zones import NY_LONG_ISLAND, LambertConformal, area_centroid, geometry


# ---------------------------------------------------------------- X1 ngày lễ
def test_floating_holidays():
    days = dict((name, day) for day, name in federal_holidays(2023))
    assert days["Martin Luther King Jr. Day"] == date(2023, 1, 16)
    assert days["Washington's Birthday"] == date(2023, 2, 20)
    assert days["Memorial Day"] == date(2023, 5, 29)
    assert days["Labor Day"] == date(2023, 9, 4)
    assert days["Columbus Day"] == date(2023, 10, 9)
    assert days["Thanksgiving Day"] == date(2023, 11, 23)
    assert len(days) == 11


def test_juneteenth_only_from_2021():
    assert len(federal_holidays(2020)) == 10
    assert (date(2021, 6, 19), "Juneteenth National Independence Day") in federal_holidays(2021)


def test_observed_days():
    assert observed(date(2022, 1, 1)) == date(2021, 12, 31)  # thứ Bảy -> thứ Sáu
    assert observed(date(2023, 1, 1)) == date(2023, 1, 2)  # Chủ nhật -> thứ Hai
    assert observed(date(2024, 7, 4)) == date(2024, 7, 4)
    rows = holiday_rows(2023, 2023)
    extra = [(r["date"], r["holiday"]) for r in rows if r["is_observed"]]
    assert extra == [(date(2023, 1, 2), "New Year's Day"), (date(2023, 11, 10), "Veterans Day")]
    assert len(rows) == 13


# ---------------------------------------------------------------- X1 thời tiết
def test_weather_table_converts_utc_to_new_york():
    # 2023-11-05: lùi đồng hồ, 05:00 và 06:00 UTC đều là 01:00 giờ New York
    times = [f"2023-11-05T0{h}:00" for h in range(4, 8)]
    raw = {"hourly": {"time": times} | {v: [1.0] * 4 for v in ["temperature_2m", "precipitation"]}}
    raw["hourly"] |= {v: [0.0] * 4 for v in ["rain", "snowfall", "wind_speed_10m"]}
    raw["hourly"]["weather_code"] = [3] * 4
    table = weather_table(raw, 2023, date(2023, 12, 31)).to_pylist()
    assert [r["time"] for r in table] == [
        datetime(2023, 11, 5, 0),
        datetime(2023, 11, 5, 1),
        datetime(2023, 11, 5, 2),
    ]
    assert table[1]["time_utc"] == datetime(2023, 11, 5, 5)


# ---------------------------------------------------------------- X2 phép chiếu
def test_lcc_matches_epsg_guidance_example():
    # EPSG Guidance Note 7-2, Lambert Conic Conformal (2SP), Texas South Central (Clarke 1866)
    texas = LambertConformal(
        lat1=28 + 23 / 60,
        lat2=30 + 17 / 60,
        lat0=27 + 50 / 60,
        lon0=-99.0,
        false_easting=2_000_000.0,
        false_northing=0.0,
        a=6378206.4,
        inv_f=294.9786982,
    )
    x, y = texas.forward(28.5, -96.0)
    assert (x, y) == pytest.approx((2963503.91, 254759.80), abs=0.05)
    lat, lon = texas.inverse(2963503.91, 254759.80)
    assert (lat, lon) == pytest.approx((28.5, -96.0), abs=1e-7)


def test_ny_long_island_known_points():
    # gốc chiếu: (40°10'N, 74°W) -> (false easting, 0)
    assert NY_LONG_ISLAND.inverse(984250.0, 0.0) == pytest.approx((40 + 1 / 6, -74.0), abs=1e-9)
    # Empire State Building: State Plane LI ~ (988,207 ftUS, 211,950 ftUS); sai số < 50 m
    lat, lon = NY_LONG_ISLAND.inverse(988207.0, 211950.0)
    assert abs(lat - 40.748440) * 111_000 < 50 and abs(lon + 73.985664) * 84_000 < 50


def test_centroid_and_geojson_orientation():
    # vòng ngoài shapefile theo chiều kim đồng hồ, lỗ ngược chiều; tâm hình vuông có lỗ lệch
    outer = [(0, 0), (0, 10), (10, 10), (10, 0), (0, 0)]
    hole = [(6, 6), (8, 6), (8, 8), (6, 8), (6, 6)]
    cx, cy = area_centroid([outer])
    assert (cx, cy) == pytest.approx((5, 5))
    cx, cy = area_centroid([outer, hole])
    assert cx < 5 and cy < 5
    proj = NY_LONG_ISLAND
    geo = geometry([[(984250 + x, 200000 + y) for x, y in r] for r in (outer, hole)], proj)
    assert geo["type"] == "Polygon" and len(geo["coordinates"]) == 2

    def signed(ring):
        return sum(x1 * y2 - x2 * y1 for (x1, y1), (x2, y2) in zip(ring, ring[1:], strict=False))

    assert signed(geo["coordinates"][0]) > 0 > signed(geo["coordinates"][1])
