"""DC2: kiểm tra phí, mã nghiệp vụ và thời gian địa phương của taxi vàng."""

from datetime import UTC, datetime, timedelta

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from test_cleaning import RULES, run, trip

from taxi.jobs.b1_silver import prepare
from taxi.schema import BASE_SCHEMA, read_trip_file


@pytest.mark.parametrize(
    ("name", "start"),
    [
        ("congestion_surcharge", datetime(2019, 2, 1)),
        ("airport_fee", datetime(2021, 3, 29)),
        ("cbd_congestion_fee", datetime(2025, 1, 5)),
    ],
)
def test_fee_boundaries(spark, name, start):
    before = start - timedelta(seconds=1)
    rows = [
        trip("before", pickup=before, **{name: None}),
        trip("existing", pickup=before, **{name: 1.25}),
        trip("start", pickup=start, **{name: None}),
        trip("after", pickup=start + timedelta(days=1), **{name: None}),
        trip("zero", pickup=start, **{name: 0.0}),
        trip("flex", pickup=start, payment_type=0, **{name: None}),
    ]
    result = run(spark, rows)
    assert result["before"][name] == 0.0
    assert result["existing"][name] == 1.25
    assert result["zero"][name] == 0.0
    for key in ("before", "existing", "zero", "flex"):
        assert "missing_fee" not in result[key].dq_flags
    for key in ("start", "after"):
        assert result[key][name] is None
        assert "missing_fee" in result[key].dq_flags
        assert not result[key].is_valid_fare
    assert result["flex"][name] is None
    assert "missing_meter_data" in result["flex"].dq_flags


def test_fee_dates_are_independent(spark):
    rows = [
        trip("mixed", pickup=datetime(2020, 6, 1), congestion_surcharge=None, airport_fee=None),
        trip("unknown", pickup_datetime=None, congestion_surcharge=None, airport_fee=None),
    ]
    result = run(spark, rows)
    mixed = result["mixed"]
    assert mixed.congestion_surcharge is None
    assert mixed.airport_fee == mixed.cbd_congestion_fee == 0.0
    assert "missing_fee" in mixed.dq_flags
    unknown = result["unknown"]
    assert unknown.congestion_surcharge is unknown.airport_fee is unknown.cbd_congestion_fee is None
    assert unknown.quarantine_reason == "missing_required"


def test_payment_metadata(spark):
    result = run(
        spark,
        [
            trip(
                "flex",
                payment_type=0,
                passenger_count=None,
                ratecode_id=None,
                store_and_fwd_flag=None,
            ),
            trip("cash", payment_type=2, tip_amount=0.0),
            trip("card", payment_type=1, tip_amount=0.0),
            trip("unknown", payment_type=None),
        ],
    )
    flex = result["flex"]
    assert flex.payment_type_name == "unknown_flex" and flex.ratecode_name == "unknown"
    assert flex.passenger_count is flex.store_and_fwd_flag is None
    assert "missing_meter_data" in flex.dq_flags and not flex.is_valid_tip
    assert flex.is_valid_demand
    for key in ("cash", "card", "unknown"):
        assert "missing_meter_data" not in result[key].dq_flags
    assert result["card"].tip_recorded and result["card"].is_valid_tip
    assert all(not result[k].tip_recorded for k in ("cash", "flex", "unknown"))


def test_vendor_and_ratecode_labels(spark):
    rows = [trip(str(v), vendor_id=v, ratecode_id=99) for v in (3, 4, 5)]
    result = run(spark, [*rows, trip("standard"), trip("unknown", ratecode_id=None)])
    for v in (3, 4, 5):
        row = result[str(v)]
        assert row.vendor_name == f"UNDOCUMENTED_{v}"
        assert row.ratecode_id == 99 and row.ratecode_name == "unknown"
    assert result["standard"].vendor_name == "Curb"
    assert result["standard"].ratecode_name == "standard"
    assert result["unknown"].ratecode_name == "unknown"


def test_helix_only_when_times_match(spark):
    result = run(
        spark,
        [
            trip("helix", vendor_id=7, minutes=0),
            trip("known", vendor_id=7, minutes=12),
            trip("other", vendor_id=2, minutes=0),
        ],
    )
    helix = result["helix"]
    assert helix.vendor_name == "Helix"
    assert helix.trip_duration_min is helix.avg_speed_mph is None
    assert "no_dropoff_time" in helix.dq_flags and "bad_duration" not in helix.dq_flags
    assert not helix.is_valid_duration and helix.is_valid_demand
    assert result["known"].trip_duration_min == 12 and result["known"].avg_speed_mph == 10
    assert "bad_duration" in result["other"].dq_flags
    assert all("no_dropoff_time" not in result[k].dq_flags for k in ("known", "other"))


def test_dst_in_historical_parquet(spark, tmp_path):
    path = str(tmp_path / "yellow_tripdata_2023-03.parquet")
    # Giao mùa, giờ thiếu, giờ lặp và một giờ bình thường cùng khung 01h.
    times = [
        ("2023-03-12 01:50", "2023-03-12 03:10"),
        ("2023-03-12 02:10", "2023-03-12 03:30"),
        ("2023-11-05 00:50", "2023-11-05 01:10"),
        ("2023-11-05 00:50", "2023-11-05 02:10"),
        ("2023-03-11 01:10", "2023-03-11 01:30"),
    ]
    pq.write_table(
        pa.table(
            {
                "tpep_pickup_datetime": [datetime.fromisoformat(a) for a, _ in times],
                "tpep_dropoff_datetime": [datetime.fromisoformat(b) for _, b in times],
                "PULocationID": [161] * len(times),
                "DOLocationID": [237] * len(times),
                "trip_distance": [2.0] * len(times),
                "VendorID": [1] * len(times),
            }
        ),
        path,
    )
    assert read_trip_file(spark, path).columns == BASE_SCHEMA.names
    raw = read_trip_file(spark, path, with_time_flags=True)
    spring, gap, overlap, autumn, normal = prepare(raw, RULES).orderBy("source_row").collect()
    assert spring.trip_duration_min == 20 and autumn.trip_duration_min == 140
    assert gap.pickup_hour == 3 and "dst_gap" in gap.dq_flags
    assert "dst_overlap" in overlap.dq_flags
    for row in (gap, overlap):
        assert row.is_valid_demand and not row.is_valid_duration
    for row in (spring, autumn, normal):
        assert row.is_valid_duration
        assert not {"dst_overlap", "dst_gap"}.intersection(row.dq_flags)


def test_dst_with_explicit_offset(spark, tmp_path):
    # Cả hai đều là 01:15 tại New York, nhưng cách nhau một giờ thực.
    path = str(tmp_path / "yellow_tripdata_2023-11.parquet")
    pq.write_table(
        pa.table(
            {
                "tpep_pickup_datetime": [datetime(2023, 11, 5, 5, 15, tzinfo=UTC)],
                "tpep_dropoff_datetime": [datetime(2023, 11, 5, 6, 15, tzinfo=UTC)],
            }
        ),
        path,
    )
    raw = read_trip_file(spark, path, with_time_flags=True)
    row = raw.selectExpr(
        "dq_flags", "unix_seconds(dropoff_datetime) - unix_seconds(pickup_datetime) AS elapsed"
    ).first()
    assert row.dq_flags == [] and row.elapsed == 3600
    other = spark.newSession()
    other.conf.set("spark.sql.session.timeZone", "UTC")
    with pytest.raises(ValueError, match="America/New_York"):
        read_trip_file(other, path, with_time_flags=True)
