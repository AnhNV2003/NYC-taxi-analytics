import json
import math
from collections import Counter
from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyarrow import fs
from test_cleaning import trip

from taxi.eda import quality as e6
from taxi.schema import BASE_SCHEMA


def test_psi_handles_unseen_codes():
    left, right = Counter({"1": 3}), Counter({"2": 3})
    assert e6.psi(left, left) == 0
    assert e6.psi(left, right) == pytest.approx(1.5 * math.log(7))
    assert e6.psi(right, left) == pytest.approx(e6.psi(left, right))
    with pytest.raises(ValueError):
        e6.psi(left, Counter())


def test_ks_handles_ties_and_nulls():
    left = Counter([1, 1, 2, 4, None])
    right = Counter([2, 3, 3, 4])
    assert e6.ks(left, right) == 0.5
    assert e6.ks(left, left) == 0
    assert e6.ks(Counter([None]), right) is None


def test_numeric_bins_and_exact_ks():
    counts = Counter([None, -1, 0, 0.5, 1, 10])
    assert e6.bins(counts, (0, 1)) == Counter({None: 1, 0: 1, 1: 2, 2: 2})
    # Hai giá trị trong cùng khoảng PSI vẫn có thể có KS khác 0.
    row = e6.compare("trip_distance", Counter([1.1]), Counter([1.2]))
    assert row["psi"] == 0 and row["ks"] == 1


def test_categorical_nulls():
    result = e6.compare("vendor_id", Counter(["1", None]), Counter(["1", "7"]))
    assert result["ks"] is None and result["psi"] > 0
    assert result["historical_nulls"] == 1 and result["simulation_nulls"] == 0
    empty = e6.compare("request_source", Counter([None]), Counter([None, None]))
    assert empty["psi"] is empty["ks"] is None


def test_quality_by_vendor(spark):
    rows = [
        trip("a", fare_amount=10.0),
        trip("b", fare_amount=-10.0),
        trip("c", fare_amount=-10.0),
        trip("d", fare_amount=-6.0, minutes=-2),
        trip(
            "e",
            vendor_id=7,
            pickup=datetime(2023, 8, 31),
            minutes=0,
            passenger_count=None,
            payment_type=0,
        ),
    ]
    df = spark.createDataFrame(rows, BASE_SCHEMA)
    results = {r.vendor_id: r for r in e6.quality_by_vendor(df, "2023-09").collect()}
    curb, helix = results[2], results[7]
    assert curb.rows == 4 and curb.negative_fare == 3
    assert curb.duplicate == curb.negative_duplicate == 1
    assert curb.refund_pairs == curb.unmatched_negative == curb.reversed_time == 1
    assert curb.outside_month == 0
    assert helix.same_time == helix.outside_month == 1
    assert helix.payment_zero == helix.missing_passengers == 1
    assert helix.refund_pairs == 0


def test_monthly_inputs(tmp_path, monkeypatch):
    monkeypatch.setattr(e6, "DATASET_DIR", tmp_path)
    monkeypatch.setattr(e6, "bronze_periods", lambda *_: {"2023-08": "bucket/aug.parquet"})
    with pytest.raises(ValueError):
        e6.input_paths(None, "2023-09", "2023-09", "2023-10")
    with pytest.raises(FileNotFoundError, match="2023-09"):
        e6.input_paths(None, "2023-08", "2023-09", "2023-09")
    path = tmp_path / "2023/09/yellow_tripdata_2023-09.parquet"
    path.parent.mkdir(parents=True)
    path.touch()
    assert e6.input_paths(None, "2023-08", "2023-09", "2023-09") == {
        "2023-08": "s3a://bucket/aug.parquet",
        "2023-09": str(path),
    }


def test_report_uses_row_weights_and_month_boundary(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(e6, "DATASET_DIR", tmp_path)
    monkeypatch.setattr(e6, "bronze_periods", lambda *_: {})
    monkeypatch.setattr(e6, "key", lambda *parts: str(tmp_path / parts[-1]))
    for month, fares in (("07", [1.0]), ("08", [2.0] * 3), ("09", [2.0])):
        folder = tmp_path / "2023" / month
        folder.mkdir(parents=True)
        pq.write_table(
            pa.table({"VendorID": [1] * len(fares), "fare_amount": fares}),
            folder / f"yellow_tripdata_2023-{month}.parquet",
        )
    report = e6.run(spark, fs.LocalFileSystem(), "2023-07", "2023-09", "2023-09")
    saved = json.loads((tmp_path / "2023-07_2023-09_2023-09.json").read_text())
    assert saved["historical_rows"] == 4 and saved["simulation_rows"] == 1
    assert saved["drift"] == report["drift"]
    metrics = {r["column"]: r for r in saved["drift"]}
    assert metrics["fare_amount"]["ks"] == 0.25
    assert metrics["request_source"]["psi"] is None
    assert sum(r["missing_pickup"] for r in saved["vendors"]) == 5
