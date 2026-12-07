"""Đối chiếu manifest Silver và từng dòng Gold của hai lần chạy cùng input."""

from __future__ import annotations

import argparse
import json
import math

import pyarrow.parquet as pq
from pyarrow import fs

from taxi.storage import object_store

VIEW_KEYS = {
    "zone_hourly_demand": ("zone_id", "window_start"),
    "od_daily": ("date", "pu_zone_id", "do_zone_id"),
    "daily_kpi": ("date",),
    "monthly_trend": ("month",),
    "dq_monthly": ("month", "source", "flag"),
    "zone_hour_baseline": ("zone_id", "day_of_week", "hour"),
    "zone_profile_168h": ("zone_id", "day_of_week", "hour"),
    "zone_net_flow": ("zone_id", "hour", "day_type"),
    "earnings_zone_hour": ("zone_id", "hour", "day_type"),
}
SILVER_FIELDS = ("rows_bronze", "rows_silver", "rows_quarantine", "dq_rule_version")


def manifest(store: fs.S3FileSystem, path: str) -> dict:
    with store.open_input_stream(path) as stream:
        return json.loads(stream.read())


def rows(store: fs.S3FileSystem, directory: str):
    for info in store.get_file_info(fs.FileSelector(directory)):
        if info.type == fs.FileType.File and info.path.endswith(".parquet"):
            with store.open_input_file(info.path) as handle:
                for batch in pq.ParquetFile(handle).iter_batches():
                    yield from batch.to_pylist()


def equivalent(left, right) -> bool:
    if isinstance(left, float) and isinstance(right, float):
        return math.isclose(left, right, rel_tol=0, abs_tol=1e-8)
    return left == right


def compare_view(store: fs.S3FileSystem, left: str, right: str, view: str, expected: int) -> None:
    fields = VIEW_KEYS[view]

    def key(row):
        return tuple(row[field] for field in fields)

    reference = {}
    for row in rows(store, f"{left}/gold/{view}"):
        identity = key(row)
        if identity in reference:
            raise RuntimeError(f"{view}: khóa trùng ở {left}: {identity}")
        reference[identity] = row
    if len(reference) != expected:
        raise RuntimeError(f"{view}: số dòng thực tế khác manifest")

    for row in rows(store, f"{right}/gold/{view}"):
        identity = key(row)
        original = reference.pop(identity, None)
        if original is None or original.keys() != row.keys():
            raise RuntimeError(f"{view}: thiếu khóa hoặc khác schema tại {identity}")
        differences = [f for f in row if not equivalent(original[f], row[f])]
        if differences:
            raise RuntimeError(f"{view}: khác giá trị tại {identity}: {differences}")
    if reference:
        raise RuntimeError(f"{view}: còn thiếu {len(reference)} dòng")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reference_bucket")
    parser.add_argument("candidate_bucket")
    parser.add_argument("months", nargs="+", help="Các partition Silver cần đối chiếu (YYYY-MM)")
    args = parser.parse_args()
    store = object_store()
    left, right = args.reference_bucket, args.candidate_bucket
    for month in args.months:
        first, second = (
            manifest(store, f"{bucket}/silver/_manifest/{month}.json") for bucket in (left, right)
        )
        if any(first[field] != second[field] for field in SILVER_FIELDS):
            raise RuntimeError(f"{month}: manifest Silver khác số dòng hoặc phiên bản rule")
        bronze, clean, quarantined = (first[field] for field in SILVER_FIELDS[:3])
        if bronze != clean + quarantined:
            raise RuntimeError(f"{month}: Bronze khác tổng Silver và quarantine")
        print(f"{month}: {bronze:,} = {clean:,} + {quarantined:,}", flush=True)

    first, second = (manifest(store, f"{bucket}/gold/_manifest.json") for bucket in (left, right))
    if any(first[k] != second[k] for k in ("batch_cutoff", "baseline_weeks", "rows")):
        raise RuntimeError("Manifest Gold khác cutoff, số tuần hoặc số dòng")
    if first["rows"].keys() != VIEW_KEYS.keys():
        raise RuntimeError("Manifest Gold thiếu view")
    for name, count in first["rows"].items():
        compare_view(store, left, right, name, count)
        print(f"{name}: {count:,} dòng khớp", flush=True)


if __name__ == "__main__":
    main()
