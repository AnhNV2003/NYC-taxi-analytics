from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq

from taxi.make_sample import build, month_range, schema_groups, trip_file


def _write(root, period, pickups, extra=None):
    columns = {"tpep_pickup_datetime": pa.array(pickups, pa.timestamp("us"))}
    columns.update(extra or {})
    path = trip_file(root, period)
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table(columns), path)


def test_month_range_crosses_year():
    assert month_range("2022-11", "2023-02") == ["2022-11", "2022-12", "2023-01", "2023-02"]


def test_build_sample(tmp_path):
    source, out = tmp_path / "parquet", tmp_path / "sample"
    day = datetime(2023, 6, 1)
    _write(source, "2016-01", [day] * 5, {"VendorID": pa.array([1] * 5, pa.int64())})
    _write(source, "2023-06", [day] * 3, {"VendorID": pa.array([1] * 3, pa.float64())})
    _write(source, "2023-07", [day] * 4, {"VendorID": pa.array([1] * 4, pa.float64())})
    sim = [
        datetime(2023, 9, 1),
        datetime(2023, 9, 7, 23),
        datetime(2023, 9, 8),
        datetime(2023, 9, 30),
    ]
    _write(source, "2023-09", sim, {"VendorID": pa.array([1] * 4, pa.float64())})

    manifest = build(source, out, ["2023-06", "2023-07"], "2023-09", datetime(2023, 9, 8), 2)

    assert manifest["history"] == {"2023-06": 3, "2023-07": 4}
    assert manifest["simulation"]["rows"] == 2
    assert pq.read_table(trip_file(out / "parquet", "2023-09")).num_rows == 2
    # Hai phiên bản schema (VendorID int64 / double): mỗi bản một file, tối đa 2 dòng, giữ kiểu gốc
    assert set(manifest["schema"]) == {"2016-01", "2023-06"}
    head = pq.read_table(out / "schema" / "yellow_tripdata_2016-01.parquet")
    assert head.num_rows == 2 and head.schema.field("VendorID").type == pa.int64()
    assert len(schema_groups(source)) == 2
