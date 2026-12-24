from __future__ import annotations

from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from taxi.columns import make_trip_uid
from taxi.schema import BASE_SCHEMA, add_derived, period_of, read_trip_file

TS = pa.timestamp("us")
I32, I64, F64, NULL = pa.int32(), pa.int64(), pa.float64(), pa.null()

# So sánh 129 file Parquet của taxi vàng NYC TLC (2016-01 đến 2026-09) theo tên,
# thứ tự và kiểu Arrow của các cột. Mỗi khóa là tháng đầu của một giai đoạn,
# kể cả khi schema cũ xuất hiện trở lại.
# Bốn giá trị đầu lần lượt là kiểu dữ liệu của các cột ID, cặp passenger_count
# và RatecodeID, congestion_surcharge và airport_fee. Hai giá trị cuối cho biết
# file có cột cbd_congestion_fee và request_source hay không.
VARIANTS = {
    "2016-01": (I64, I64, NULL, NULL, False, False),
    "2018-01": (I64, I64, F64, F64, False, False),
    "2018-02": (I64, I64, NULL, NULL, False, False),
    "2018-06": (I64, I64, F64, NULL, False, False),
    "2018-07": (I64, F64, NULL, NULL, False, False),
    "2018-09": (I64, F64, F64, NULL, False, False),
    "2018-10": (I64, F64, NULL, NULL, False, False),
    "2018-11": (I64, F64, F64, NULL, False, False),
    "2018-12": (I64, F64, NULL, NULL, False, False),
    "2019-01": (I64, F64, F64, NULL, False, False),
    "2020-08": (I64, F64, F64, F64, False, False),
    "2020-10": (I64, F64, F64, NULL, False, False),
    "2020-11": (I64, F64, F64, F64, False, False),
    "2023-02": (I32, I64, F64, F64, False, False),
    "2025-01": (I32, I64, F64, F64, True, False),
    "2026-06": (I32, I64, F64, F64, True, True),
}


def _raw_schema(period: str) -> pa.Schema:
    id_type, count_type, congestion, airport, cbd, request = VARIANTS[period]
    modern = id_type == I32
    fields = [
        ("VendorID", id_type),
        ("tpep_pickup_datetime", TS),
        ("tpep_dropoff_datetime", TS),
        ("passenger_count", count_type),
        ("trip_distance", F64),
        ("RatecodeID", count_type),
        ("store_and_fwd_flag", pa.large_string() if modern else pa.string()),
        ("PULocationID", id_type),
        ("DOLocationID", id_type),
        ("payment_type", I64),
        ("fare_amount", F64),
        ("extra", F64),
        ("mta_tax", F64),
        ("tip_amount", F64),
        ("tolls_amount", F64),
        ("improvement_surcharge", F64),
        ("total_amount", F64),
        ("congestion_surcharge", congestion),
        ("Airport_fee" if modern else "airport_fee", airport),
    ]
    if cbd:
        fields.append(("cbd_congestion_fee", F64))
    if request:
        fields.append(("request_source", pa.large_string()))
    return pa.schema(fields)


def test_schema_timeline():
    schemas = [_raw_schema(period) for period in VARIANTS]
    assert list(VARIANTS) == sorted(VARIANTS)
    assert len(schemas) == 16
    assert len(set(schemas)) == 9
    assert all(a != b for a, b in zip(schemas[:-1], schemas[1:], strict=True))


def _write_variant(tmp_path, period: str) -> str:
    year, month = map(int, period.split("-"))
    schema = _raw_schema(period)
    n = 3
    data = {}
    for field in schema:
        name, typ = field.name, field.type
        if pa.types.is_null(typ):
            data[name] = [None] * n
        elif pa.types.is_timestamp(typ):
            minute = 0 if name.startswith("tpep_pickup") else 15
            data[name] = [datetime(year, month, 2, 8 + i, minute) for i in range(n)]
        elif pa.types.is_string(typ) or pa.types.is_large_string(typ):
            data[name] = ["N"] * n
        elif name.lower() == "airport_fee":
            data[name] = [1.75, None, 0.0]
        elif name == "congestion_surcharge":
            data[name] = [2.5, None, 0.0]
        elif name == "cbd_congestion_fee":
            data[name] = [0.75, None, 0.0]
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
    path = _write_variant(tmp_path, period)
    df = read_trip_file(spark, path)
    assert [(f.name, f.dataType) for f in df.schema] == [(f.name, f.dataType) for f in BASE_SCHEMA]
    rows = df.orderBy("source_row").collect()
    assert [r.trip_uid for r in rows] == [make_trip_uid(period, i) for i in range(3)]
    first = rows[0]
    assert first.pickup_datetime == datetime(int(period[:4]), int(period[5:]), 2, 8, 0)
    assert first.pu_location_id == 161 and first.passenger_count == 1
    assert first.record_version == 1 and first.record_status == "active"
    assert first.source_period == period
    assert first.ratecode_id == 1 and first.vendor_id == 1
    assert first.store_and_fwd_flag == "N"
    assert [r.source_row for r in rows] == [0, 1, 2]
    assert all(r.source_file.endswith(f"yellow_tripdata_{period}.parquet") for r in rows)
    _, _, congestion, airport, cbd, request = VARIANTS[period]
    assert first.request_source == ("N" if request else None)
    for col, present, value in (
        ("airport_fee", airport == F64, 1.75),
        ("congestion_surcharge", congestion == F64, 2.5),
        ("cbd_congestion_fee", cbd, 0.75),
    ):
        assert [r[col] for r in rows] == ([value, None, 0.0] if present else [None] * 3)


def test_add_derived(spark, tmp_path):
    path = _write_variant(tmp_path, "2026-06")
    row = add_derived(read_trip_file(spark, path)).orderBy("source_row").first()
    assert row.trip_duration_min == 15.0
    assert row.avg_speed_mph == 4.0
    assert row.vendor_name == "CMT" and row.payment_type_name == "credit_card"
    assert row.ratecode_name == "standard" and row.tip_recorded is True
    assert (row.pickup_hour, row.year, row.month) == (8, 2026, 6)
    # 2026-06-02 là thứ Ba
    assert row.day_of_week == 2
