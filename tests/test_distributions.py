"""E2: kiểm tra khoảng log, các ngưỡng DC4 và cụm lỗi."""

import pyarrow.parquet as pq
import pytest
from test_cleaning import trip

from taxi.eda import distributions as e2
from taxi.schema import BASE_SCHEMA, add_derived


def frame(spark, rows):
    return add_derived(spark.createDataFrame(rows, BASE_SCHEMA))


def test_log_bins_and_missing(spark):
    values = [None, float("nan"), -2.0, -0.5, 0.0, 0.5, 1.0, 1.99, 2.0]
    df = frame(spark, [trip(str(i), fare_amount=x) for i, x in enumerate(values)])
    hist = e2.distributions(df, "2023-09").collect()
    assert {r.log2_bucket: r["count"] for r in hist if r.measure == "fare_amount"} == {
        "missing": 2,
        "-1": 1,
        "--1": 1,
        "zero": 1,
        "+-1": 1,
        "+0": 2,
        "+1": 1,
    }
    assert len(e2.MEASURES) == 14
    for name in e2.MEASURES:
        assert sum(r["count"] for r in hist if r.measure == name) == len(values)


def test_thresholds_and_absent_fee(spark):
    rows = [trip(str(i), trip_distance=x) for i, x in enumerate([2.0] * 8 + [0.0, 100.0, 100.01])]
    df = frame(spark, rows)
    stats = {r.measure: r for r in e2.thresholds(df, "2023-09").collect()}
    distance = stats["trip_distance"]
    assert distance.iqr_low == distance.iqr_high == 2
    assert (distance.percentile_outliers, distance.iqr_outliers, distance.business_outliers) == (
        0,
        3,
        2,
    )
    fee = stats["cbd_congestion_fee"]
    assert fee.observed == 0 and fee.business_outliers is None and fee.p999 is None
    with pytest.raises(ValueError, match="2023-09"):
        e2.thresholds(df.limit(0), "2023-09")


def test_dc4_boundaries(spark):
    rows = [
        trip(
            "ok",
            minutes=240,
            passenger_count=6,
            fare_amount=1000.0,
            tip_amount=500.0,
            tolls_amount=200.0,
        ),
        trip("helix", minutes=0, vendor_id=7),
        trip("short", minutes=1, passenger_count=0),
        trip(
            "too_far",
            minutes=241,
            fare_amount=1000.01,
            tip_amount=500.01,
            tolls_amount=201.0,
            passenger_count=7,
        ),
        trip("fast", minutes=15, trip_distance=20.0, tip_amount=20.0),
        trip("faster", minutes=15, trip_distance=20.01, total_amount=0.0),
    ]
    result = {
        r.measure: r.business_outliers
        for r in e2.thresholds(frame(spark, rows), "2023-09").collect()
    }
    assert result["trip_duration_min"] == result["passenger_count"] == result["tip_amount"] == 2
    assert result["fare_amount"] == result["total_amount"] == result["tolls_amount"] == 1
    assert result["avg_speed_mph"] == 2


def test_cluster_overlap_and_rewrite(spark, tmp_path):
    rows = [
        trip("a", minutes=-1, fare_amount=-9.0, tip_amount=133000000.0, trip_distance=19000000.0),
        trip("b", minutes=1440),
        trip("c", minutes=1441, fare_amount=-2.0),
    ]
    df = frame(spark, rows)
    for _ in range(2):
        e2.write_month(df, "2023-09", str(tmp_path))

    def read(folder):
        return pq.read_table(tmp_path / folder / "period=2023-09").to_pylist()

    groups = {r["cluster"]: r for r in read("error_clusters")}
    assert set(groups) == {
        "negative_fare",
        "extreme_tip",
        "extreme_distance",
        "negative_duration",
        "over_24h",
    }
    assert groups["negative_fare"]["rows"] == 2
    assert groups["negative_fare"]["example_trip_uid"] == "a"
    assert groups["over_24h"]["rows"] == 1
    assert len(read("thresholds")) == 14
    assert sum(r["count"] for r in read("distributions")) == 14 * len(rows)
