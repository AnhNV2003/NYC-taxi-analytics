"""Tải dữ liệu yellow taxi của NYC TLC (parquet theo tháng) từ 2016 đến tháng mới nhất."""

from __future__ import annotations

import argparse
import re
import sys
import time
from datetime import date
from pathlib import Path

import requests

from project_config import PROJECT_ROOT

TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
DATASET = "yellow"
DEFAULT_START = "2016-01"
# TLC công bố mỗi tháng trễ khoảng hai tháng.
LATEST_LOOKBACK_MONTHS = 12
CHUNK_SIZE = 1024 * 1024
YEAR_MONTH_RE = re.compile(r"(?P<year>\d{4})-(?P<month>\d{2})")

YearMonth = tuple[int, int]


def parse_year_month(value: str) -> YearMonth:
    match = YEAR_MONTH_RE.fullmatch(value)
    if not match:
        raise argparse.ArgumentTypeError(f"expected YYYY-MM, got {value!r}")
    year, month = int(match["year"]), int(match["month"])
    if not 1 <= month <= 12:
        raise argparse.ArgumentTypeError(f"month must be 01-12, got {value!r}")
    return year, month


def format_year_month(year_month: YearMonth) -> str:
    return f"{year_month[0]}-{year_month[1]:02d}"


def previous_month(year_month: YearMonth) -> YearMonth:
    year, month = year_month
    return (year - 1, 12) if month == 1 else (year, month - 1)


def month_range(start: YearMonth, end: YearMonth) -> list[YearMonth]:
    months = []
    year, month = start
    while (year, month) <= end:
        months.append((year, month))
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)
    return months


def file_name(year_month: YearMonth) -> str:
    return f"{DATASET}_tripdata_{format_year_month(year_month)}.parquet"


def remote_exists(session: requests.Session, url: str) -> bool:
    response = session.head(url, timeout=30, allow_redirects=True)
    return response.status_code == 200


def detect_latest_month(
    session: requests.Session, base_url: str, today: date | None = None
) -> YearMonth:
    """Tìm tháng mới nhất đã có file, dò lùi từ tháng hiện tại."""
    candidate = ((today or date.today()).year, (today or date.today()).month)
    for _ in range(LATEST_LOOKBACK_MONTHS):
        if remote_exists(session, f"{base_url}/{file_name(candidate)}"):
            return candidate
        candidate = previous_month(candidate)
    raise RuntimeError(
        f"No {DATASET} file found in the last {LATEST_LOOKBACK_MONTHS} months at {base_url}. "
        "Check network access (some proxies block the TLC CDN) or pass --end YYYY-MM."
    )


def download_file(session: requests.Session, url: str, target: Path, retries: int = 3) -> bool:
    """Tải vào file tạm .part, chỉ đổi tên thành file thật khi tải đủ."""
    part = target.with_name(target.name + ".part")
    for attempt in range(1, retries + 1):
        try:
            with session.get(url, stream=True, timeout=60) as response:
                response.raise_for_status()
                expected = int(response.headers.get("Content-Length", 0))
                written = 0
                with part.open("wb") as file:
                    for chunk in response.iter_content(chunk_size=CHUNK_SIZE):
                        file.write(chunk)
                        written += len(chunk)
            if expected and written != expected:
                raise OSError(f"incomplete download: {written} of {expected} bytes")
            part.replace(target)
            return True
        except (requests.RequestException, OSError) as exc:
            part.unlink(missing_ok=True)
            print(f"  attempt {attempt}/{retries} failed: {exc}")
            if attempt < retries:
                time.sleep(2**attempt)
    return False


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--start",
        type=parse_year_month,
        default=parse_year_month(DEFAULT_START),
        help=f"Tháng đầu, YYYY-MM (mặc định: {DEFAULT_START})",
    )
    parser.add_argument(
        "--end",
        type=parse_year_month,
        help="Tháng cuối, YYYY-MM (mặc định: tháng mới nhất TLC đã công bố)",
    )
    parser.add_argument("--output-dir", default=str(PROJECT_ROOT / "dataset/parquet"))
    parser.add_argument("--retries", type=int, default=3, help="Số lần thử cho mỗi file")
    parser.add_argument("--pause", type=float, default=1.0, help="Số giây nghỉ giữa hai lần tải")
    parser.add_argument("--base-url", default=TLC_BASE_URL, help=argparse.SUPPRESS)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    output_dir = Path(args.output_dir).expanduser().resolve()
    base_url = args.base_url.rstrip("/")

    with requests.Session() as session:
        end = args.end or detect_latest_month(session, base_url)
        months = month_range(args.start, end)
        if not months:
            print(f"Nothing to do: start {format_year_month(args.start)} is after end.")
            return 0
        print(
            f"Yellow taxi {format_year_month(args.start)} -> {format_year_month(end)}: "
            f"{len(months)} months into {output_dir}"
        )

        downloaded, skipped, failed = 0, 0, []
        for index, year_month in enumerate(months, start=1):
            name = file_name(year_month)
            target = output_dir / str(year_month[0]) / f"{year_month[1]:02d}" / name
            if target.exists():
                skipped += 1
                print(f"[{index}/{len(months)}] skip (exists): {name}")
                continue

            target.parent.mkdir(parents=True, exist_ok=True)
            print(f"[{index}/{len(months)}] downloading: {name}")
            if download_file(session, f"{base_url}/{name}", target, retries=args.retries):
                downloaded += 1
            else:
                failed.append(name)
            time.sleep(args.pause)

    print(f"\nDone: downloaded={downloaded}, skipped={skipped}, failed={len(failed)}")
    for name in failed:
        print(f"  failed: {name}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
