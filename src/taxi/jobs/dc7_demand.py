"""DC7: ghi bộ dữ liệu zone × giờ với các tập chia theo thời gian."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from project_config import HISTORICAL_START, SIM_START
from taxi.cleaning import load_rules
from taxi.es import zones
from taxi.jobs.b3_gold import parse_cutoff, read_gold_manifest
from taxi.ml.data import gold_hourly
from taxi.ml.features import HISTORY_HOURS, HORIZONS, TARGETS, build_features, complete_grid
from taxi.storage import ML, key, object_store

VALIDATION_START = datetime(2022, 12, 1)
DATASET = "demand_zone_hour"


def split_features(frame, validation, test, cutoff):
    """Mốc chia áp dụng cả thời điểm feature và giờ đích cuối cùng."""
    last_target = frame["hour"] + pd.Timedelta(hours=max(HORIZONS))
    complete = frame.dropna(subset=TARGETS).copy()
    complete = complete.loc[last_target < cutoff]
    hour = complete["hour"]
    last_target = last_target.loc[complete.index]
    same_split = ((hour < validation) == (last_target < validation)) & (
        (hour < test) == (last_target < test)
    )
    complete = complete.loc[same_split].copy()
    hour = complete["hour"]
    complete["split"] = "train"
    complete.loc[hour >= validation, "split"] = "validation"
    complete.loc[hour >= test, "split"] = "test"
    return complete


def build(start, end):
    cutoff = parse_cutoff(read_gold_manifest()["batch_cutoff"])
    if end > cutoff:
        raise ValueError(f"Gold mới có dữ liệu trước {cutoff.isoformat()}")
    if start >= end:
        raise ValueError("Ngày bắt đầu phải đứng trước ngày kết thúc")
    warmup = timedelta(hours=HISTORY_HOURS)
    start = max(start, datetime.fromisoformat(HISTORICAL_START) + warmup)
    test = datetime.fromisoformat(SIM_START)
    ids = [zone_id for zone_id in zones() if 0 < zone_id < 264]
    if not ids:
        raise RuntimeError("Thiếu danh mục zone")
    fs = object_store()
    version = f"{datetime.now(UTC):%Y%m%dT%H%M%S}-{uuid4().hex[:8]}"
    root = key(ML, DATASET, "versions", version)
    cursor = start
    totals = {"train": 0, "validation": 0, "test": 0}
    schema = {}
    while cursor < end:
        next_month = (pd.Timestamp(cursor).normalize() + pd.offsets.MonthBegin()).to_pydatetime()
        stop = min(end, next_month)
        observed_until = min(stop + timedelta(hours=max(HORIZONS)), end)
        lo = cursor - warmup
        series = gold_hourly(lo, observed_until)
        if series.empty:
            raise RuntimeError(f"Không có dữ liệu gold cho khoảng {lo} → {observed_until}")
        frame = build_features(complete_grid(series, lo, observed_until, zones=ids))
        frame = frame.loc[(frame.hour >= cursor) & (frame.hour < stop)]
        frame = split_features(frame, VALIDATION_START, test, end)
        frame["covid_period"] = (frame.hour >= pd.Timestamp("2020-03-01")) & (
            frame.hour < pd.Timestamp("2021-07-01")
        )
        frame["after_fare_increase"] = frame.hour >= pd.Timestamp("2022-12-19")
        table = pa.Table.from_pandas(frame, preserve_index=False)
        schema = {field.name: str(field.type) for field in table.schema}
        pq.write_table(
            table, f"{root}/month={cursor:%Y-%m}/data.parquet", filesystem=fs, compression="zstd"
        )
        for name, count in frame["split"].value_counts().items():
            totals[name] += int(count)
        cursor = stop

    if not sum(totals.values()):
        raise RuntimeError("Thiếu dữ liệu có nhãn sau thời gian khởi tạo")
    metadata = {
        "version": version,
        "path": root,
        "start": start.isoformat(),
        "end": end.isoformat(),
        "gold_cutoff": cutoff.isoformat(),
        "validation_start": VALIDATION_START.isoformat(),
        "test_start": test.isoformat(),
        "rows": totals,
        "rule_version": load_rules().version,
        "schema": schema,
    }
    encoded = json.dumps(metadata, indent=2).encode()
    for path in (f"{root}/_meta.json", key(ML, DATASET, "_meta.json")):
        with fs.open_output_stream(path) as file:
            file.write(encoded)
    return metadata


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--start", type=datetime.fromisoformat, default=datetime.fromisoformat(HISTORICAL_START)
    )
    parser.add_argument("--end", type=datetime.fromisoformat)
    args = parser.parse_args()
    cutoff = parse_cutoff(read_gold_manifest()["batch_cutoff"])
    print(json.dumps(build(args.start, args.end or cutoff), indent=2))


if __name__ == "__main__":
    main()
