"""Nguồn dữ liệu cho dự báo zone x giờ.

- Train: gold (số chuyến theo giờ) + silver (chuyến, để tính số đã công bố tại mốc phát).
- Dự báo: ES batch alias + realtime tại batch_cutoff (O4) + `realtime-trips`.
- Cả hai dùng chung `reference/` (thời tiết, ngày lễ, tâm zone) và `taxi.ml.features`.
"""

from __future__ import annotations

import io
from datetime import datetime, timedelta

import pandas as pd
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from elasticsearch import helpers

from taxi.es import NY, iso_ny
from taxi.ml.features import (
    A2_HISTORY_HOURS,
    VENDOR_SOURCE,
    Context,
    build_features,
    complete_grid,
    trip_visibility,
)
from taxi.storage import GOLD, REFERENCE, SILVER_TRIPS, key, object_store

BATCH_ALIAS = "batch-zone_hourly_demand"
REALTIME_INDEX = "realtime-zone-demand"
TRIPS_INDEX = "realtime-trips"
ZONE_IDS = range(1, 264)


def _to_ny_naive(col: pd.Series) -> pd.Series:
    if not pd.api.types.is_datetime64_any_dtype(col):
        col = pd.to_datetime(col, utc=True)
    if col.dt.tz is None:
        return col
    return col.dt.tz_convert(NY).dt.tz_localize(None)


def gold_hourly(start: datetime, end: datetime) -> pd.DataFrame:
    """(zone_id, hour, pickups) từ gold/zone_hourly_demand trong [start, end) giờ New York."""
    dataset = ds.dataset(key(GOLD, "zone_hourly_demand"), filesystem=object_store())
    lo, hi = pd.Timestamp(start, tz=NY), pd.Timestamp(end, tz=NY)
    if dataset.schema.field("window_start").type.tz is None:
        # parquet INT96 cũ: pyarrow đọc ra giờ New York không kèm múi giờ
        lo, hi = lo.tz_localize(None), hi.tz_localize(None)
    table = dataset.to_table(
        columns=["zone_id", "window_start", "pickups"],
        filter=(ds.field("window_start") >= lo) & (ds.field("window_start") < hi),
    )
    df = table.to_pandas().rename(columns={"window_start": "hour"})
    df["hour"] = _to_ny_naive(df["hour"])
    return df


def silver_trips(start: datetime, end: datetime) -> pd.DataFrame:
    """Chuyến hợp lệ đón trong [start, end) giờ New York: pickup, dropoff, zone_id, source."""
    lo, hi = pd.Timestamp(start, tz=NY), pd.Timestamp(end, tz=NY)
    # file tháng có thể chứa chuyến đón sát ranh giới tháng: đọc thêm tháng trước
    months = pd.period_range(
        lo.tz_localize(None) - pd.DateOffset(months=1), hi.tz_localize(None), freq="M"
    )
    parts = None
    for m in months:
        part = (ds.field("year") == m.year) & (ds.field("month") == m.month)
        parts = part if parts is None else parts | part
    dataset = ds.dataset(key(SILVER_TRIPS), filesystem=object_store(), partitioning="hive")
    table = dataset.to_table(
        columns=["pickup_datetime", "dropoff_datetime", "pu_location_id", "vendor_id"],
        filter=parts
        & ds.field("is_valid_demand")
        & (ds.field("record_status") == "active")
        & (ds.field("pu_location_id") >= 1)
        & (ds.field("pu_location_id") <= 263)
        & (ds.field("pickup_datetime") >= lo)
        & (ds.field("pickup_datetime") < hi),
    )
    return trips_from_silver(table.to_pandas())


def trips_from_silver(df: pd.DataFrame) -> pd.DataFrame:
    """Cột silver -> (pickup, dropoff, zone_id, source); nguồn suy từ hãng như simulator."""
    return pd.DataFrame(
        {
            "pickup": pd.to_datetime(df["pickup_datetime"], utc=True),
            "dropoff": pd.to_datetime(df["dropoff_datetime"], utc=True),
            "zone_id": df["pu_location_id"],
            "source": df["vendor_id"].map(VENDOR_SOURCE).fillna("curb"),
        }
    )


def realtime_trips(es, start: datetime, end: datetime) -> pd.DataFrame:
    """Chuyến hợp lệ trong `realtime-trips` đón trong [start, end): cùng cột với `silver_trips`."""
    query = {
        "bool": {
            "filter": [
                {"term": {"record_status": "active"}},
                {"term": {"is_valid_demand": True}},
                {"range": {"pu_location_id": {"gte": 1, "lte": 263}}},
                {"range": {"pickup_datetime": {"gte": iso_ny(start), "lt": iso_ny(end)}}},
            ]
        }
    }
    rows = helpers.scan(
        es,
        index=TRIPS_INDEX,
        query={"query": query},
        _source=["pickup_datetime", "dropoff_datetime", "pu_location_id", "source"],
        size=5000,
        ignore_unavailable=True,
    )
    return trips_from_es([h["_source"] for h in rows])


def trips_from_es(docs: list[dict]) -> pd.DataFrame:
    """Document `realtime-trips` -> cùng cột với `trips_from_silver`."""
    df = pd.DataFrame(
        docs, columns=["pickup_datetime", "dropoff_datetime", "pu_location_id", "source"]
    )
    return pd.DataFrame(
        {
            "pickup": pd.to_datetime(df["pickup_datetime"], utc=True),
            "dropoff": pd.to_datetime(df["dropoff_datetime"], utc=True),
            "zone_id": df["pu_location_id"],
            "source": df["source"],
        }
    )


def reference(start: datetime, end: datetime) -> dict:
    """Thời tiết, ngày lễ, tâm zone từ `reference/` (X1, X2) cho khoảng [start, end)."""
    fs = object_store()
    weather = pd.concat(
        [
            pq.read_table(
                key(REFERENCE, "weather_hourly", f"weather_hourly_{year}.parquet"), filesystem=fs
            ).to_pandas()
            for year in range(start.year, end.year + 1)
        ],
        ignore_index=True,
    )
    holidays = pq.read_table(
        key(REFERENCE, "holidays", "us_federal_holidays.parquet"), filesystem=fs
    ).to_pandas()
    with fs.open_input_stream(key(REFERENCE, "taxi_zone_centroids.csv")) as f:
        zones = pd.read_csv(io.BytesIO(f.read()))
    return {
        "weather": weather,
        "holidays": dict(zip(holidays["date"], holidays["holiday"], strict=True)),
        "zones": zones,
    }


def training_features(start: datetime, end: datetime) -> pd.DataFrame:
    """Bảng feature (kể cả A2) cho các giờ [start, end) từ gold + silver; nhãn NaN sau `end`."""
    lo = start - timedelta(hours=A2_HISTORY_HOURS)
    series = gold_hourly(lo, end)
    # số đã công bố chỉ cần cho 2 giờ đón trước mốc phát
    visibility = trip_visibility(silver_trips(start - timedelta(hours=2), end))
    ctx = Context(visibility=visibility, **reference(lo, end))
    feats = build_features(complete_grid(series, lo, end, zones=ZONE_IDS), ctx)
    return feats[feats["hour"] >= start].reset_index(drop=True)


def _scan(es, index: str, start: datetime, end: datetime, extra: list | None = None):
    query = {
        "bool": {
            "filter": [
                {"range": {"window_start": {"gte": iso_ny(start), "lt": iso_ny(end)}}},
                {"term": {"grain": "1h"}},
                *(extra or []),
            ]
        }
    }
    for hit in helpers.scan(
        es,
        index=index,
        query={"query": query},
        _source=["zone_id", "window_start", "pickups", "batch_cutoff"],
        size=5000,
        ignore_unavailable=True,
    ):
        yield hit["_source"]


def serving_hourly(es, start: datetime, end: datetime) -> pd.DataFrame:
    """Gộp lambda: batch trước batch_cutoff, realtime từ batch_cutoff (O4)."""
    batch = pd.DataFrame(list(_scan(es, BATCH_ALIAS, start, end)))
    cutoff = None
    if len(batch) and "batch_cutoff" in batch:
        cutoff = _to_ny_naive(batch["batch_cutoff"]).max()
    rt_start = max(start, cutoff.to_pydatetime()) if cutoff is not None else start
    live = pd.DataFrame(list(_scan(es, REALTIME_INDEX, rt_start, end)))
    frames = []
    for layer, df in (("batch", batch), ("realtime", live)):
        if len(df):
            df = df.rename(columns={"window_start": "hour"}).assign(layer=layer)
            df["hour"] = _to_ny_naive(df["hour"])
            frames.append(df[["zone_id", "hour", "pickups", "layer"]])
    if not frames:
        return pd.DataFrame(columns=["zone_id", "hour", "pickups"])
    out = pd.concat(frames, ignore_index=True)
    if cutoff is not None:
        # batch chỉ lấy trước cutoff, realtime chỉ lấy từ cutoff
        out = out[(out["hour"] < cutoff) == (out["layer"] == "batch")]
    return out.drop(columns="layer")


def serving_context(es, issue: datetime) -> Context:
    """Context A2 tại mốc phát `issue`: chuyến đã công bố của 2 giờ đón trước + reference."""
    trips = realtime_trips(es, issue - timedelta(hours=2), issue)
    lo = issue - timedelta(hours=A2_HISTORY_HOURS + 1)
    return Context(visibility=trip_visibility(trips), **reference(lo, issue))
