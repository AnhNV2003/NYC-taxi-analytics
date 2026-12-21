from dataclasses import replace
from datetime import datetime, timedelta

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from simulator.build import load_period
from simulator.config import load_config
from taxi import sample_variants as sample


def write_month(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    times = [
        sample.START - timedelta(microseconds=1),
        sample.START,
        sample.END - timedelta(microseconds=1),
        sample.END,
        None,
    ]
    pq.write_table(pa.table({"tpep_pickup_datetime": times}), path)


def test_sample_offline(tmp_path):
    source, output = tmp_path / "raw", tmp_path / "sample"
    for period in (*sample.HISTORY, sample.SIMULATION):
        write_month(source / sample.relative_path(period))
    assert len(set(sample.PERIODS)) == 16
    for period in sample.PERIODS:
        path = source / sample.relative_path(period)
        path.parent.mkdir(parents=True, exist_ok=True)
        # Thay đổi kiểu và tên cột để kiểm tra mẫu giữ nguyên schema của từng file.
        modern = period >= "2023-02"
        data = {
            "tpep_pickup_datetime": [datetime.strptime(period, "%Y-%m")] * 1001,
            "VendorID": pa.array(range(1001), type=pa.int32() if modern else pa.int64()),
            "Airport_fee" if modern else "airport_fee": [1.75 if modern else None] * 1001,
        }
        pq.write_table(pa.table(data), path)

    before = {p: sample.checksum(p) for p in source.rglob("*.parquet")}
    result = sample.build_sample(source, output, offline=True)
    assert len(result["files"]) == 20
    for key, record in result["files"].items():
        assert record["sha256"] == sample.checksum(output / key)
    for period in sample.HISTORY:
        rel = sample.relative_path(period)
        assert sample.checksum(output / "historical" / rel) == before[source / rel]
    week = pq.read_table(output / "simulation" / sample.relative_path(sample.SIMULATION))
    assert week.column(0).to_pylist() == [sample.START, sample.END - timedelta(microseconds=1)]
    for period in sample.PERIODS:
        table = pq.read_table(output / "schema_variants" / sample.relative_path(period))
        assert table.schema == pq.read_schema(source / sample.relative_path(period))
        assert table["VendorID"].to_pylist() == list(range(1000))
    assert sample.build_sample(source, output, offline=True) == result
    assert {p: sample.checksum(p) for p in source.rglob("*.parquet")} == before


def test_resume_and_verify_cache(tmp_path, monkeypatch):
    source, output = tmp_path / "raw", tmp_path / "sample"
    calls = []

    def download(session, url, target):
        calls.append(target.name)
        if len(calls) == 2:
            return False
        write_month(target)
        return True

    monkeypatch.setattr(sample, "download_file", download)
    with pytest.raises(RuntimeError, match="2023-07"):
        sample.build_sample(source, output)
    result = sample.build_sample(source, output)
    assert len(calls) == 21
    assert not (output / ".partial.json").exists()
    assert sample.build_sample(source, output, offline=True) == result
    (output / "historical" / sample.relative_path("2023-06")).write_bytes(b"broken")
    with pytest.raises(FileNotFoundError, match="2023-06"):
        sample.build_sample(source, output, offline=True)


def test_simulator_keeps_monthly_uid(tmp_path):
    rel = sample.relative_path(sample.SIMULATION)
    original = tmp_path / "raw" / rel
    week = tmp_path / "simulation" / rel
    week.parent.mkdir(parents=True)
    write_month(original)
    sample.extract(original, week, "simulation")
    cfg = replace(load_config(), start=sample.START, end=sample.END)
    frames = [
        load_period(replace(cfg, dataset_dir=tmp_path / folder), sample.SIMULATION)[0]
        for folder in ("raw", "simulation")
    ]
    expected = frames[0].loc[frames[0].pickup_datetime >= sample.START, "trip_uid"]
    assert (
        frames[1].trip_uid.tolist() == expected.tolist() == ["202309-000000001", "202309-000000002"]
    )
    assert "_tlc_source_row" not in frames[1]


def test_protect_source(tmp_path):
    with pytest.raises(ValueError, match="tách biệt"):
        sample.build_sample(tmp_path, tmp_path / "sample")


def test_no_pickups_in_week(tmp_path):
    path = tmp_path / "outside.parquet"
    pq.write_table(pa.table({"tpep_pickup_datetime": [sample.END]}), path)
    with pytest.raises(ValueError, match="Không có chuyến"):
        sample.extract(path, tmp_path / "week.parquet", "simulation")
