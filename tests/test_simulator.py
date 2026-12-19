from __future__ import annotations

import gzip
import json
from dataclasses import replace
from datetime import datetime, timedelta

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml
from fastapi.testclient import TestClient
from pyarrow import fs

from simulator.app import create_app
from simulator.build import build, build_period, load_period, upload
from simulator.clock import VirtualClock
from simulator.config import DEFAULT_CONFIG, SimConfig
from simulator.store import load_truth

START, END = datetime(2023, 9, 1), datetime(2023, 9, 2)
N = 2000


def _dataset(root):
    rng = np.random.default_rng(1)
    pickup = [START + timedelta(seconds=int(s)) for s in sorted(rng.integers(0, 86000, N))]
    table = pa.table(
        {
            "VendorID": pa.array(rng.choice([1, 2, 2, 2, 6, 7], N), pa.int32()),
            "tpep_pickup_datetime": pa.array(pickup, pa.timestamp("us")),
            "tpep_dropoff_datetime": pa.array(
                [p + timedelta(minutes=12) for p in pickup], pa.timestamp("us")
            ),
            "passenger_count": pa.array(rng.integers(1, 4, N), pa.int64()),
            "trip_distance": rng.uniform(0.5, 10, N).round(2),
            "RatecodeID": pa.array(np.ones(N, dtype=int), pa.int64()),
            "store_and_fwd_flag": ["N"] * N,
            "PULocationID": pa.array(rng.integers(1, 264, N), pa.int32()),
            "DOLocationID": pa.array(rng.integers(1, 264, N), pa.int32()),
            "payment_type": pa.array(rng.choice([1, 2], N), pa.int64()),
            "fare_amount": rng.uniform(5, 50, N).round(2),
            "extra": np.ones(N),
            "mta_tax": np.full(N, 0.5),
            "tip_amount": np.full(N, 2.0),
            "tolls_amount": np.zeros(N),
            "improvement_surcharge": np.ones(N),
            "total_amount": rng.uniform(10, 60, N).round(2),
            "congestion_surcharge": np.full(N, 2.5),
            "Airport_fee": np.zeros(N),
        }
    )
    path = root / "2023" / "09"
    path.mkdir(parents=True)
    pq.write_table(table, path / "yellow_tripdata_2023-09.parquet")


@pytest.fixture(scope="module")
def cfg(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("sim")
    _dataset(tmp / "parquet")
    raw = yaml.safe_load(DEFAULT_CONFIG.read_text())
    raw["http"].update(rate_429=0, rate_5xx=0)
    config = SimConfig(START, END, 60.0, raw["seed"], tmp / "store", tmp / "parquet", raw)
    build(config)
    return config


def _client(cfg, at: datetime) -> TestClient:
    clock = VirtualClock(at, 0.0, 0.0, cfg.publish_end)  # speedup 0: đồng hồ đứng yên
    return TestClient(create_app(cfg, clock, api_key="dev-key"))


def test_build_is_deterministic_and_complete(cfg):
    rec1, truth1 = build_period(cfg, "2023-09")
    rec2, truth2 = build_period(cfg, "2023-09")
    assert rec1.equals(rec2) and truth1.equals(truth2)
    assert len(truth1) == N and truth1["trip_uid"].is_unique
    manifest = json.loads((cfg.store_dir / "manifest.json").read_text())
    assert manifest["trips"] == N
    # mỗi chuyến có đúng một bản version 1 không phải bản lặp
    v1 = rec1[(rec1["version"] == 1) & ~rec1["dup"]]
    assert v1["trip_uid"].is_unique and len(v1) == N
    assert (rec1["available_at"] < cfg.publish_end).all()


def test_curb_requires_key_and_paginates_without_gaps(cfg):
    client = _client(cfg, datetime(2023, 9, 1, 12))
    assert client.get("/curb/v2/trips").status_code == 401
    seen, cursor = [], None
    while True:
        params = {"limit": 100} | ({"cursor": cursor} if cursor else {})
        r = client.get("/curb/v2/trips", params=params, headers={"X-API-Key": "dev-key"})
        assert r.status_code == 200
        body = r.json()
        seen += [(i["trip_id"], i["version"]) for i in body["data"]]
        cursor = body["next_cursor"]
        if not body["has_more"]:
            break
    rec, _ = build_period(cfg, "2023-09")
    expected = rec[(rec["source"] == "curb") & (rec["available_at"] <= datetime(2023, 9, 1, 12))]
    assert len(seen) == len(expected)
    assert client.get("/curb/v3/trips", headers={"X-API-Key": "dev-key"}).status_code == 404


def test_cmt_listing_and_files(cfg):
    client = _client(cfg, datetime(2023, 9, 1, 6, 7))
    files = client.get("/cmt/files").json()
    names = [f["name"] for f in files]
    assert names[-1].endswith(".tmp") and "cmt_trips_20230901_0600.csv.gz" in names
    raw = client.get("/cmt/files/cmt_trips_20230901_0600.csv.gz").content
    text = gzip.decompress(raw).decode("utf-8-sig", errors="replace")
    assert text.startswith("TripID,Rev,Status")
    assert client.get("/cmt/files/cmt_trips_20230901_0700.csv.gz").status_code == 404


def test_push_and_portal(cfg):
    client = _client(cfg, datetime(2023, 9, 1, 10))
    html = client.get("/portal/").text
    assert "Hourly trip summary" in html and "<table class='summary'>" in html
    assert client.get("/clock").json()["virtual_now"].startswith("2023-09-01T10:00")


def test_curb_corrections_are_filtered_before_pagination(cfg):
    end = datetime(2023, 9, 2, 12)
    client = _client(cfg, end)
    rec, _ = build_period(cfg, "2023-09")
    expected = rec[(rec.source == "curb") & (rec.available_at <= end) & (rec.version > 1)]
    assert len(expected) > 2
    params = {"updated_since": START.isoformat(), "limit": 2}
    count = 0
    while True:
        response = client.get("/curb/v2/trips", params=params, headers={"X-API-Key": "dev-key"})
        response.raise_for_status()
        payload = response.json()
        count += len(payload["data"])
        if not payload["has_more"]:
            break
        params["cursor"] = payload["next_cursor"]
    assert count == len(expected)


def test_load_period_keeps_file_position_as_trip_uid(cfg):
    lo, hi = START + timedelta(hours=6), START + timedelta(hours=12)
    df, window = load_period(replace(cfg, start=lo, end=hi), "2023-09")
    pickup = pq.read_table(cfg.dataset_dir / "2023" / "09" / "yellow_tripdata_2023-09.parquet")[
        "tpep_pickup_datetime"
    ].to_pandas()
    rows = np.flatnonzero(((pickup >= lo) & (pickup < hi)).to_numpy())
    assert window == (lo, hi) and 0 < len(df) < N
    assert df["trip_uid"].tolist() == [f"202309-{i:09d}" for i in rows]
    assert (df["pickup_datetime"] == pickup.iloc[rows].reset_index(drop=True)).all()


def test_extend_keeps_existing_records(cfg, tmp_path):
    first = replace(cfg, end=START + timedelta(hours=12), store_dir=tmp_path / "store")
    build(first)
    before = {p: p.read_bytes() for p in first.store_dir.rglob("*.parquet")}
    stats = build(replace(first, end=END), extend=True)
    assert all(p.read_bytes() == data for p, data in before.items())
    truth = load_truth(first.store_dir)
    assert truth["trip_uid"].is_unique and len(truth) == N == stats["trips"]
    assert (stats["start"], stats["end"]) == (START.isoformat(), END.isoformat())
    with pytest.raises(ValueError):
        build(replace(first, end=END), extend=True)


def test_clock_resumes_from_pause(tmp_path):
    path = tmp_path / "clock.json"
    end = START + timedelta(days=5)
    clock = VirtualClock(START, 0.0, 0.0, end)
    clock.pause(path)
    again = VirtualClock.load_or_start(path, START, end, 60.0)
    assert START <= again.now() < START + timedelta(minutes=5)
    assert "paused_at" not in json.loads(path.read_text())


def test_upload_copies_truth_and_portal_once(cfg, tmp_path):
    from taxi.storage import key

    store = fs.SubTreeFileSystem(str(tmp_path), fs.LocalFileSystem())
    for name in ("truth", "portal"):
        store.create_dir(key("sim_store", name))
    assert upload(cfg, store) == 2
    copied = store.get_file_info(key("sim_store", "truth", "2023-09.parquet"))
    assert copied.size == (cfg.store_dir / "truth" / "2023-09.parquet").stat().st_size
    assert upload(cfg, store) == 0
