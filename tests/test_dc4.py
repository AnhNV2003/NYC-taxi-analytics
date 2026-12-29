"""DC4: kiểm tra sát ngưỡng và tác động lên từng mục đích phân tích."""

from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq
from test_cleaning import RULES, run, trip

from taxi.cleaning import clean_trips, for_ml
from taxi.jobs.b1_silver import prepare
from taxi.schema import BASE_SCHEMA, add_derived, read_trip_file


def test_boundaries(spark):
    # Mỗi dòng gồm tên cờ, trường hợp không bật và trường hợp bật cờ.
    cases = [
        ("bad_distance", dict(trip_distance=100.0), dict(trip_distance=100.01)),
        ("bad_distance", dict(trip_distance=0.01), dict(trip_distance=0.0)),
        ("bad_duration", dict(minutes=1.1), dict(minutes=1)),
        ("bad_duration", dict(minutes=240), dict(minutes=241)),
        ("bad_duration", dict(minutes=2), dict(minutes=-1)),
        ("bad_duration", dict(vendor_id=7, minutes=0), dict(vendor_id=None, minutes=0)),
        (
            "implausible_speed",
            dict(minutes=15, trip_distance=20.0),
            dict(minutes=15, trip_distance=20.1),
        ),
        ("bad_amount", dict(fare_amount=1000.0), dict(fare_amount=1000.01)),
        ("bad_amount", dict(total_amount=0.01), dict(total_amount=0.0)),
        ("bad_amount", dict(fare_amount=0.01, tip_amount=0.0), dict(fare_amount=0.0)),
        ("bad_amount", dict(fare_amount=-2.0, record_status="voided"), dict(fare_amount=-2.0)),
        ("bad_amount", dict(tip_amount=13.61), dict(tip_amount=13.62)),
        (
            "bad_amount",
            dict(tip_amount=500.0, fare_amount=600.0),
            dict(tip_amount=500.01, fare_amount=600.0),
        ),
        ("bad_amount", dict(tolls_amount=200.0), dict(tolls_amount=200.01)),
        ("unknown_zone", dict(pu_location_id=263), dict(pu_location_id=264)),
        ("unknown_zone", dict(do_location_id=263), dict(do_location_id=265)),
        ("out_of_period", dict(source_period="2023-09"), dict(source_period="2023-08")),
        ("inconsistent_total", dict(total_amount=19.66), dict(total_amount=19.67)),
        ("inconsistent_total", dict(total_amount=19.56), dict(total_amount=19.55)),
        ("fare_residual_outlier", dict(fare_amount=20.26), dict(fare_amount=20.27)),
        ("fare_residual_outlier", dict(fare_amount=6.96), dict(fare_amount=6.95)),
        ("fare_residual_outlier", dict(fare_amount=40.0, ratecode_id=2), dict(fare_amount=40.0)),
        (
            "fare_residual_outlier",
            dict(fare_amount=40.0, pickup=datetime(2022, 12, 18)),
            dict(fare_amount=40.0, pickup=datetime(2022, 12, 19)),
        ),
    ]
    rows = [
        trip(f"{i}-{j}", **kw) for i, (_, a, b) in enumerate(cases) for j, kw in enumerate((a, b))
    ]
    result = run(spark, rows)
    for i, (flag, _, _) in enumerate(cases):
        normal, bad = result[f"{i}-0"], result[f"{i}-1"]
        assert flag not in normal.dq_flags, (i, normal.dq_flags)
        assert flag in bad.dq_flags, (i, bad.dq_flags)
        if flag == "fare_residual_outlier":
            assert bad.is_valid_fare
        for purpose in RULES.purposes:
            if flag in RULES.flags_invalidating(purpose):
                assert not bad["is_valid_" + purpose]


def test_passengers_only_masked_for_ml(spark):
    values = [None, 0, 1, 6, 7]
    rows = [trip(str(i), passenger_count=n) for i, n in enumerate(values)]
    df = clean_trips(add_derived(spark.createDataFrame(rows, BASE_SCHEMA)), RULES)
    assert [r.passenger_count for r in df.orderBy("trip_uid").collect()] == values
    assert [r.passenger_count for r in for_ml(df).orderBy("trip_uid").collect()] == [
        None,
        None,
        1,
        6,
        None,
    ]


def test_dataset_range(spark):
    dates = ["2015-12-31 23:59:59", "2016-01-01", "2026-09-30 23:59:59", "2026-10-01"]
    rows = run(spark, [trip(d, pickup=datetime.fromisoformat(d)) for d in dates])
    for i, d in enumerate(dates):
        if i in (0, 3):
            assert rows[d].quarantine_reason == "pickup_out_of_range"
            assert not any(rows[d]["is_valid_" + p] for p in RULES.purposes)
        else:
            assert rows[d].quarantine_reason is None


def test_invalid_cast_and_missing_required(spark, tmp_path):
    path = str(tmp_path / "yellow_tripdata_2023-09.parquet")
    pq.write_table(
        pa.table(
            {
                "tpep_pickup_datetime": ["2023-09-01 10:00:00"] * 3,
                "tpep_dropoff_datetime": ["2023-09-01 10:10:00"] * 3,
                "PULocationID": ["161", "invalid", None],
                "DOLocationID": [237] * 3,
                "fare_amount": ["12.50", "13.50", None],
            }
        ),
        path,
    )
    df = read_trip_file(spark, path, with_time_flags=True)
    good, wrong, missing = prepare(df, RULES).orderBy("source_row").collect()
    assert good.fare_amount == 12.5 and good.quarantine_reason is None
    assert wrong.quarantine_reason == "invalid_cast" and "cast_error" in wrong.dq_flags
    assert missing.quarantine_reason == "missing_required" and "cast_error" not in missing.dq_flags
