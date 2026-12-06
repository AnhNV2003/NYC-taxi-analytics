"""Nguồn chuỗi pickups theo zone x giờ: gold (train) và serving ES batch + realtime (dự báo)."""

from __future__ import annotations

from datetime import datetime

import pandas as pd
import pyarrow.dataset as ds
from elasticsearch import helpers

from taxi.es import NY, iso_ny
from taxi.storage import GOLD, key, object_store

BATCH_ALIAS = "batch-zone_hourly_demand"
REALTIME_INDEX = "realtime-zone-demand"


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
