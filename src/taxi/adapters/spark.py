"""Bọc adapter S1 cho Spark (batch lẫn streaming) bằng `mapInArrow`.

`parse_values` trả về MỘT DataFrame gộp, cột `kind` = trip | error | portal; tách bằng `trips_of`,
`dlq_of`, `portal_of`. Giờ New York được đổi tường minh sang UTC khi ghi Arrow, nên kết quả không
phụ thuộc session timezone (hiển thị đúng giờ New York khi session timezone = America/New_York).
Dùng Arrow thay vì pandas để không vướng lỗi tương thích PySpark với pandas 3.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Iterator
from datetime import datetime

import pyarrow as pa
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from taxi.adapters import ERROR_COLUMNS, PORTAL_COLUMNS, parse_envelope
from taxi.adapters.common import NY, Context
from taxi.schema import BASE_SCHEMA, conform

PORTAL_TYPES = {
    "hour": T.TimestampType(),
    "zone": T.IntegerType(),
    "trips": T.LongType(),
    "revenue": T.DoubleType(),
    "avg_fare": T.DoubleType(),
    "avg_tip": T.DoubleType(),
    "layout": T.IntegerType(),
    "page": T.IntegerType(),
}
PARSED_SCHEMA = T.StructType(
    [T.StructField("kind", T.StringType(), False)]
    + list(BASE_SCHEMA.fields)
    + [T.StructField(c, T.StringType(), True) for c in ERROR_COLUMNS if c != "source"]
    + [T.StructField(c, PORTAL_TYPES[c], True) for c in PORTAL_COLUMNS]
)
_ARROW_TYPES = {
    T.StringType(): pa.string(),
    T.IntegerType(): pa.int32(),
    T.LongType(): pa.int64(),
    T.DoubleType(): pa.float64(),
    T.TimestampType(): pa.timestamp("us", tz="UTC"),
}
ARROW_SCHEMA = pa.schema(
    [pa.field(f.name, _ARROW_TYPES[f.dataType], f.nullable) for f in PARSED_SCHEMA.fields]
)
_TIMESTAMPS = [f.name for f in PARSED_SCHEMA.fields if isinstance(f.dataType, T.TimestampType)]


def _rows(values: Iterable[str | None]) -> Iterator[dict]:
    for value in values:
        try:
            env = json.loads(value)
        except (TypeError, ValueError) as exc:
            ctx = Context(None, None, None, None)
            yield {"kind": "error", **ctx.error("invalid_envelope", str(exc), str(value))}
            continue
        result = parse_envelope(env)
        source = env.get("source") if isinstance(env, dict) else None
        yield from ({"kind": "trip", **t} for t in result.trips)
        yield from ({"kind": "error", **e} for e in result.errors)
        yield from ({"kind": "portal", "source": source, **p} for p in result.portal_rows)


def _localize(row: dict) -> dict:
    # naive New York -> có múi giờ, Arrow tự đổi sang UTC
    for name in _TIMESTAMPS:
        ts = row.get(name)
        if isinstance(ts, datetime):
            row[name] = ts.replace(tzinfo=NY)
    return row


def _parse_batches(batches: Iterator[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
    for batch in batches:
        rows = [_localize(r) for r in _rows(batch.column("value").to_pylist())]
        if rows:
            yield pa.RecordBatch.from_pylist(rows, schema=ARROW_SCHEMA)


def parse_values(df: DataFrame, value_col: str = "value") -> DataFrame:
    """Cột `value_col` chứa envelope JSON (chuỗi hoặc binary của Kafka) -> DataFrame gộp."""
    values = df.select(F.col(value_col).cast("string").alias("value"))
    return values.mapInArrow(_parse_batches, PARSED_SCHEMA)


def trips_of(parsed: DataFrame) -> DataFrame:
    return conform(parsed.where(F.col("kind") == "trip"))


def dlq_of(parsed: DataFrame) -> DataFrame:
    return parsed.where(F.col("kind") == "error").select(*ERROR_COLUMNS)


def portal_of(parsed: DataFrame) -> DataFrame:
    return parsed.where(F.col("kind") == "portal").select(*PORTAL_COLUMNS)
