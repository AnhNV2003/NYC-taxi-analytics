from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from taxi.eda import profile as e1
from taxi.schema import read_trip_file


def test_profile_by_column(spark, tmp_path):
    path = str(tmp_path / "yellow_tripdata_2018-06.parquet")
    pq.write_table(
        pa.table(
            {
                "fare_amount": [-2.0, 0.0, None, 4.0, 4.0],
                "airport_fee": pa.nulls(5),
                "store_and_fwd_flag": ["Y", "N", None, "N", "N"],
                "tpep_pickup_datetime": [datetime(2018, 6, 1, 8)] * 5,
                "VendorID": [1, 2, 1, None, 2],
            }
        ),
        path,
    )
    rows = {r["column"]: r for r in e1.profile(spark, path)}
    fare = rows["fare_amount"]
    assert fare["month"] == "2018-06-01"
    assert fare["rows"] == 5 and fare["distinct_count"] == 3
    assert fare["null_count"] == fare["zero"] == fare["negative"] == 1
    assert fare["null_rate"] == fare["zero_rate"] == fare["negative_rate"] == 0.2
    assert (fare["min"], fare["max"]) == (-2.0, 4.0)
    assert fare["percentiles"] == [-2, -2, -2, 0, 4, 4, 4]
    assert rows["airport_fee"]["null_rate"] == 1
    assert rows["airport_fee"]["distinct_count"] == 0
    assert rows["store_and_fwd_flag"]["zero_rate"] is None
    assert rows["store_and_fwd_flag"]["min_text"] == "N"
    assert rows["tpep_pickup_datetime"]["max_text"] == "2018-06-01 08:00:00"
    assert rows["VendorID"]["data_type"] == "bigint"


def test_empty_file(spark, tmp_path):
    path = str(tmp_path / "yellow_tripdata_2023-06.parquet")
    pq.write_table(pa.table({"fare_amount": pa.array([], type=pa.float64())}), path)
    (row,) = e1.profile(spark, path)
    assert row["rows"] == row["distinct_count"] == 0
    assert row["zero_rate"] is row["negative_rate"] is row["null_rate"] is None
    assert row["percentiles"] is None


def test_code_frequencies(spark, tmp_path):
    path = str(tmp_path / "yellow_tripdata_2023-06.parquet")
    pq.write_table(pa.table({"payment_type": [0, 1, 1, None]}), path)
    counts = e1.code_frequencies(read_trip_file(spark, path), "2023-06").collect()
    by_code = {(r.column, r.code): r["count"] for r in counts}
    assert by_code["payment_type", "0"] == 1
    assert by_code["payment_type", "1"] == 2
    assert by_code["payment_type", None] == 1
    assert by_code["request_source", None] == 4
    for name in e1.CODES:
        assert sum(r["count"] for r in counts if r.column == name) == 4


def test_input_paths(tmp_path, monkeypatch):
    monkeypatch.setattr(e1, "DATASET_DIR", tmp_path)
    monkeypatch.setattr(e1, "object_store", lambda: None)
    monkeypatch.setattr(e1, "bronze_periods", lambda *_: {"2023-08": "bucket/aug.parquet"})
    for month in ("08", "09"):
        folder = tmp_path / "2023" / month
        folder.mkdir(parents=True)
        (folder / f"yellow_tripdata_2023-{month}.parquet").touch()
    paths = e1.input_paths("2023-08", "2023-09")
    assert paths["2023-08"] == "s3a://bucket/aug.parquet"
    assert paths["2023-09"].endswith("yellow_tripdata_2023-09.parquet")
    with pytest.raises(FileNotFoundError, match="2023-07"):
        e1.input_paths("2023-07", "2023-09")
    with pytest.raises(ValueError):
        e1.input_paths("2023-09", "2023-08")


def test_profile_only_writes_both_gold_tables(spark, tmp_path, monkeypatch):
    period = "2026-06"
    path = tmp_path / f"yellow_tripdata_{period}.parquet"
    pq.write_table(pa.table({"request_source": ["HV0003", None], "tip_amount": [0.0, -1.0]}), path)
    monkeypatch.setattr(e1, "input_paths", lambda *_: {period: str(path)})
    monkeypatch.setattr(e1, "s3a", lambda *_: str(tmp_path))
    e1.run(spark, period, period, include_histograms=False, publish=False)
    profiles = pq.read_table(tmp_path / "column_profile" / f"period={period}").to_pylist()
    tip = next(r for r in profiles if r["column"] == "tip_amount")
    assert tip["zero_rate"] == tip["negative_rate"] == 0.5
    codes = pq.read_table(tmp_path / "codes" / f"period={period}").to_pylist()
    assert {r["code"] for r in codes if r["column"] == "request_source"} == {"HV0003", None}
    assert not (tmp_path / "distributions").exists()
