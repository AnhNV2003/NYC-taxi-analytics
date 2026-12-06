from __future__ import annotations

from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from taxi.columns import make_trip_uid
from taxi.schema import BASE_SCHEMA, add_derived, period_of, read_trip_file

TS = pa.timestamp("us")
COMMON = [
    ("tpep_pickup_datetime", TS),
    ("tpep_dropoff_datetime", TS),
    ("trip_distance", pa.float64()),
    ("store_and_fwd_flag", pa.string()),
    ("payment_type", pa.int64()),
    ("fare_amount", pa.float64()),
    ("extra", pa.float64()),
    ("mta_tax", pa.float64()),
    ("tip_amount", pa.float64()),
    ("tolls_amount", pa.float64()),
    ("improvement_surcharge", pa.float64()),
    ("total_amount", pa.float64()),
]

# Đại diện 9 nhóm schema quét được từ dữ liệu thật (2016-01 → 2026-09)
VARIANTS = {
    "2016-01": dict(
        id=pa.int64(), pc=pa.int64(), rc=pa.int64(), cs=pa.null(), af=("airport_fee", pa.null())
    ),
    "2018-01": dict(
        id=pa.int64(),
        pc=pa.int64(),
        rc=pa.int64(),
        cs=pa.float64(),
        af=("airport_fee", pa.float64()),
    ),
    "2018-06": dict(
        id=pa.int64(), pc=pa.int64(), rc=pa.int64(), cs=pa.float64(), af=("airport_fee", pa.null())
    ),
    "2018-07": dict(
        id=pa.int64(), pc=pa.float64(), rc=pa.float64(), cs=pa.null(), af=("airport_fee", pa.null())
    ),
    "2019-01": dict(
        id=pa.int64(),
        pc=pa.float64(),
        rc=pa.float64(),
        cs=pa.float64(),
        af=("airport_fee", pa.null()),
    ),
    "2021-01": dict(
        id=pa.int64(),
        pc=pa.float64(),
        rc=pa.float64(),
        cs=pa.float64(),
        af=("airport_fee", pa.float64()),
    ),
    "2023-02": dict(
        id=pa.int32(),
        pc=pa.int64(),
        rc=pa.int64(),
        cs=pa.float64(),
        af=("Airport_fee", pa.float64()),
    ),
    "2025-01": dict(
        id=pa.int32(),
        pc=pa.int64(),
        rc=pa.int64(),
        cs=pa.float64(),
        af=("Airport_fee", pa.float64()),
        cbd=True,
    ),
    "2026-06": dict(
        id=pa.int32(),
        pc=pa.int64(),
        rc=pa.int64(),
        cs=pa.float64(),
        af=("Airport_fee", pa.float64()),
        cbd=True,
        rs=True,
    ),
}


def _write_variant(tmp_path, period: str, v: dict) -> str:
    year, month = map(int, period.split("-"))
    fields = [
        ("VendorID", v["id"]),
        ("passenger_count", v["pc"]),
        ("RatecodeID", v["rc"]),
        ("PULocationID", v["id"]),
        ("DOLocationID", v["id"]),
        *COMMON,
        ("congestion_surcharge", v["cs"]),
        v["af"],
    ]
    if v.get("cbd"):
        fields.append(("cbd_congestion_fee", pa.float64()))
    if v.get("rs"):
        fields.append(("request_source", pa.large_string()))
    schema = pa.schema(fields)
    n = 3
    data = {}
    for name, typ in fields:
        if pa.types.is_null(typ):
            data[name] = [None] * n
        elif pa.types.is_timestamp(typ):
            minute = 0 if name.startswith("tpep_pickup") else 15
            data[name] = [datetime(year, month, 2, 8 + i, minute) for i in range(n)]
        elif pa.types.is_string(typ) or pa.types.is_large_string(typ):
            data[name] = ["N"] * n
        elif name in ("PULocationID", "DOLocationID"):
            data[name] = [161, 237, 132]
        else:
            data[name] = [1] * n
    path = tmp_path / f"yellow_tripdata_{period}.parquet"
    pq.write_table(pa.table(data, schema=schema), path)
    return str(path)


def test_period_and_uid():
    assert period_of("s3a://b/x/yellow_tripdata_2023-09.parquet") == "2023-09"
    assert make_trip_uid("2023-09", 42) == "202309-000000042"
    with pytest.raises(ValueError):
        period_of("trips.parquet")


@pytest.mark.parametrize("period", list(VARIANTS))
def test_read_trip_file_every_schema_variant(spark, tmp_path, period):
    path = _write_variant(tmp_path, period, VARIANTS[period])
    df = read_trip_file(spark, path)
    assert [(f.name, f.dataType) for f in df.schema] == [(f.name, f.dataType) for f in BASE_SCHEMA]
    rows = df.orderBy("source_row").collect()
    assert [r.trip_uid for r in rows] == [make_trip_uid(period, i) for i in range(3)]
    first = rows[0]
    assert first.pickup_datetime == datetime(int(period[:4]), int(period[5:]), 2, 8, 0)
    assert first.pu_location_id == 161 and first.passenger_count == 1
    assert first.record_version == 1 and first.record_status == "active"
    assert first.source_period == period
    if period == "2026-06":
        assert first.request_source == "N"
    if VARIANTS[period]["af"][0] == "Airport_fee":
        assert first.airport_fee == 1.0


def test_add_derived(spark, tmp_path):
    path = _write_variant(tmp_path, "2026-06", VARIANTS["2026-06"])
    row = add_derived(read_trip_file(spark, path)).orderBy("source_row").first()
    assert row.trip_duration_min == 15.0
    assert row.avg_speed_mph == 4.0
    assert row.vendor_name == "CMT" and row.payment_type_name == "credit_card"
    assert row.ratecode_name == "standard" and row.tip_recorded is True
    assert (row.pickup_hour, row.year, row.month) == (8, 2026, 6)
    # 2026-06-02 là thứ Ba
    assert row.day_of_week == 2
