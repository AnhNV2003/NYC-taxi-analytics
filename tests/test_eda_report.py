"""E7: kiểm tra phạm vi, mẫu số và mốc chia tập."""

from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from taxi.eda import profile, quality, report


def test_hours_zones_and_empty_month(spark):
    df = spark.createDataFrame(
        [
            (datetime(2023, 8, day, h), h, z, 2.0, 10.0, 12.0, 15.0)
            for day, h, z in [
                (1, 7, 10),
                (1, 18, 11),
                (2, 18, 11),
                (1, 9, 264),
                (1, 9, 265),
                (2, 7, None),
            ]
        ],
        "pickup_datetime timestamp, pickup_hour int, pu_location_id int, trip_distance double, "
        "fare_amount double, total_amount double, trip_duration_min double",
    )
    result = report.demand(df, "2023-08")
    assert result["valid"] == sum(result["hourly"]) == 3
    assert result["peak_hour"] == 18
    assert result["top_zones"] == [(11, 2), (10, 1)] and result["top10_share"] == 1
    empty = report.demand(df, "2023-07")
    assert empty["valid"] == 0 and empty["peak_hour"] is empty["top10_share"] is None


def test_single_period_offline(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(profile, "DATASET_DIR", tmp_path)
    monkeypatch.setattr(profile, "object_store", lambda: pytest.fail("Không được kết nối Silo"))
    path = tmp_path / "2023" / "08" / "yellow_tripdata_2023-08.parquet"
    path.parent.mkdir(parents=True)
    pq.write_table(pa.table({"VendorID": [1, 2], "fare_amount": [11.0, 12.0]}), path)
    paths = profile.input_paths("2023-08", "2023-08", local=True)
    result = quality.analyze(spark, paths, "2023-09")
    assert result["historical_rows"] == 2 and result["simulation_rows"] == 0
    assert result["drift"] == []
    with pytest.raises(FileNotFoundError, match="2023-09"):
        profile.input_paths("2023-08", "2023-09", local=True)
