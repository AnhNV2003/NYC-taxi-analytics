"""X1: thời tiết theo giờ của NYC (Open-Meteo archive) và ngày lễ liên bang Mỹ.

- Thời tiết: tải từng năm (lấy theo UTC rồi tự đổi sang giờ New York cho đúng ngày đổi giờ),
  cache JSON thô ở `dataset/reference/weather/`; ghi parquet theo năm vào
  `reference/weather_hourly/` trên object store.
- Ngày lễ: tính trong code (kể cả ngày nghỉ bù khi lễ rơi vào cuối tuần) ->
  `reference/holidays/us_federal_holidays.parquet`.

Chạy: `python -m taxi.jobs.x1_external [--start 2016] [--end-date 2026-09-30] [--refresh]`.
"""

from __future__ import annotations

import argparse
import calendar
import json
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq
import requests

from project_config import PROJECT_ROOT
from taxi.storage import REFERENCE, key, object_store

NY = ZoneInfo("America/New_York")
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
LAT, LON = 40.7128, -74.0060
VARIABLES = [
    "temperature_2m",
    "precipitation",
    "rain",
    "snowfall",
    "wind_speed_10m",
    "weather_code",
]
USER_AGENT = "nyc-taxi-analytics/0.1"
LOCAL_DIR = PROJECT_ROOT / "dataset" / "reference"

MON, THU = 0, 3


# ---------------------------------------------------------------- ngày lễ
def nth_weekday(year: int, month: int, weekday: int, n: int) -> date:
    """Thứ `weekday` lần thứ n trong tháng; n = -1 là lần cuối."""
    days = [d for d in calendar.Calendar().itermonthdates(year, month) if d.month == month]
    matches = [d for d in days if d.weekday() == weekday]
    return matches[n if n < 0 else n - 1]


def observed(day: date) -> date:
    """Lễ rơi vào thứ Bảy nghỉ bù thứ Sáu trước đó, Chủ nhật nghỉ bù thứ Hai sau đó."""
    if day.weekday() == 5:
        return day - timedelta(days=1)
    if day.weekday() == 6:
        return day + timedelta(days=1)
    return day


def federal_holidays(year: int) -> list[tuple[date, str]]:
    """Ngày lễ liên bang theo luật (5 U.S.C. 6103) của năm `year` (ngày thật, chưa nghỉ bù)."""
    days = [
        (date(year, 1, 1), "New Year's Day"),
        (nth_weekday(year, 1, MON, 3), "Martin Luther King Jr. Day"),
        (nth_weekday(year, 2, MON, 3), "Washington's Birthday"),
        (nth_weekday(year, 5, MON, -1), "Memorial Day"),
        (date(year, 7, 4), "Independence Day"),
        (nth_weekday(year, 9, MON, 1), "Labor Day"),
        (nth_weekday(year, 10, MON, 2), "Columbus Day"),
        (date(year, 11, 11), "Veterans Day"),
        (nth_weekday(year, 11, THU, 4), "Thanksgiving Day"),
        (date(year, 12, 25), "Christmas Day"),
    ]
    if year >= 2021:  # Juneteenth thành lễ liên bang từ 17/6/2021
        days.append((date(year, 6, 19), "Juneteenth National Independence Day"))
    return sorted(days)


def holiday_rows(start_year: int, end_year: int) -> list[dict]:
    """Mỗi lễ một dòng ngày thật; thêm một dòng `is_observed` nếu ngày nghỉ bù khác ngày thật."""
    rows = []
    for year in range(start_year, end_year + 1):
        for day, name in federal_holidays(year):
            rows.append({"date": day, "holiday": name, "actual_date": day, "is_observed": False})
            off = observed(day)
            if off != day:
                rows.append({"date": off, "holiday": name, "actual_date": day, "is_observed": True})
    return sorted(rows, key=lambda r: (r["date"], r["holiday"]))


# ---------------------------------------------------------------- thời tiết
def fetch_year(year: int, end: date, session: requests.Session, retries: int = 6) -> dict:
    """Một năm dữ liệu theo giờ (UTC); thêm 1 ngày hai đầu để phủ đủ giờ New York."""
    params = {
        "latitude": LAT,
        "longitude": LON,
        "start_date": (date(year, 1, 1) - timedelta(days=1)).isoformat(),
        "end_date": (min(date(year, 12, 31), end) + timedelta(days=1)).isoformat(),
        "hourly": ",".join(VARIABLES),
        "timezone": "GMT",
    }
    delay = 5.0
    for attempt in range(retries):
        try:
            resp = session.get(ARCHIVE_URL, params=params, timeout=120)
        except requests.RequestException as exc:
            print(f"  {year}: lỗi mạng {exc}, thử lại ({attempt + 1})")
        else:
            if resp.status_code == 200:
                return resp.json()
            print(f"  {year}: HTTP {resp.status_code}, thử lại ({attempt + 1})")
        time.sleep(delay)
        delay = min(delay * 2, 120)
    raise RuntimeError(f"Open-Meteo: không tải được năm {year}")


def weather_table(raw: dict, year: int, end: date) -> pa.Table:
    """JSON Open-Meteo (UTC) -> bảng theo giờ New York của năm `year`, tới hết ngày `end`."""
    hourly = raw["hourly"]
    rows: dict[datetime, dict] = {}
    for i, stamp in enumerate(hourly["time"]):
        utc = datetime.fromisoformat(stamp).replace(tzinfo=UTC)
        local = utc.astimezone(NY).replace(tzinfo=None)
        if local.year != year or local.date() > end or local in rows:
            continue  # giờ lặp khi lùi đồng hồ (tháng 11): giữ giờ đầu tiên
        rows[local] = {
            "time": local,
            "time_utc": utc.replace(tzinfo=None),
            **{v: hourly[v][i] for v in VARIABLES},
        }
    schema = pa.schema(
        [
            ("time", pa.timestamp("us")),
            ("time_utc", pa.timestamp("us")),
            *[(v, pa.int32() if v == "weather_code" else pa.float64()) for v in VARIABLES],
        ]
    )
    return pa.Table.from_pylist(list(rows.values()), schema=schema)


def load_weather(year: int, end: date, refresh: bool, session: requests.Session) -> pa.Table:
    last = min(date(year, 12, 31), end)
    cache = LOCAL_DIR / "weather" / f"open_meteo_{year}_{last:%m%d}.json"
    if refresh or not cache.is_file():
        cache.parent.mkdir(parents=True, exist_ok=True)
        cache.write_text(json.dumps(fetch_year(year, end, session)))
        time.sleep(1.0)  # lịch sự với API miễn phí
    return weather_table(json.loads(cache.read_text()), year, end)


# ---------------------------------------------------------------- ghi kết quả
def write(table: pa.Table, local: Path, remote: str, s3) -> None:
    local.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, local)
    pq.write_table(table, remote, filesystem=s3)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", type=int, default=2016, help="năm đầu")
    parser.add_argument("--end-date", type=date.fromisoformat, default=date(2026, 9, 30))
    parser.add_argument("--refresh", action="store_true", help="tải lại cả năm đã cache")
    args = parser.parse_args(argv)
    s3 = object_store()

    holidays = pa.Table.from_pylist(holiday_rows(args.start, args.end_date.year))
    write(
        holidays,
        LOCAL_DIR / "holidays" / "us_federal_holidays.parquet",
        key(REFERENCE, "holidays", "us_federal_holidays.parquet"),
        s3,
    )
    print(f"holidays: {holidays.num_rows} dòng")

    session = requests.Session()
    session.headers["User-Agent"] = USER_AGENT
    total = 0
    for year in range(args.start, args.end_date.year + 1):
        table = load_weather(year, args.end_date, args.refresh, session)
        name = f"weather_hourly_{year}.parquet"
        write(
            table,
            LOCAL_DIR / "weather_hourly" / name,
            key(REFERENCE, "weather_hourly", name),
            s3,
        )
        total += table.num_rows
        print(f"weather {year}: {table.num_rows} giờ")
    print(f"weather: {total} giờ -> {key(REFERENCE, 'weather_hourly')}")


if __name__ == "__main__":
    main()
