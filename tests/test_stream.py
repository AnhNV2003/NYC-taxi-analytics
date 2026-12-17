import copy
import json
import os
from datetime import datetime, timedelta

from test_adapters import curb_page, envelope

from taxi.cleaning import load_rules
from taxi.es import NY
from taxi.jobs.stream import (
    TRIP_FIELDS,
    Names,
    affected_windows,
    demand_doc,
    floor_window,
    trip_doc,
    trip_stream,
    window_starts,
    window_stats,
)

AT = datetime(2023, 9, 1, 8)


def test_floor_window():
    ts = datetime(2023, 9, 1, 8, 7, 59)
    assert floor_window(ts, timedelta(minutes=5)) == datetime(2023, 9, 1, 8, 5)
    assert floor_window(ts, timedelta(hours=1)) == datetime(2023, 9, 1, 8)


def test_sliding_window_starts():
    ts = datetime(2023, 9, 1, 8, 7)
    starts = window_starts(ts, timedelta(hours=1), timedelta(minutes=15))
    assert starts == [AT - timedelta(minutes=m) for m in (0, 15, 30, 45)]
    assert window_starts(ts, timedelta(hours=1), timedelta(hours=1)) == [AT]


def test_affected_windows_cover_pickup_and_dropoff():
    row = {
        "pickup_datetime": datetime(2023, 9, 1, 8, 58),
        "dropoff_datetime": datetime(2023, 9, 1, 9, 3),
        "pu_location_id": 161,
        "do_location_id": 237,
    }
    out = affected_windows([row])
    assert out["5m"] == {(161, datetime(2023, 9, 1, 8, 55)), (237, datetime(2023, 9, 1, 9, 0))}
    assert out["1h"] == {(161, AT), (237, datetime(2023, 9, 1, 9))}
    slide = {ws for z, ws in out["1h_slide15m"] if z == 161}
    assert slide == {AT + timedelta(minutes=m) for m in (0, 15, 30, 45)}
    assert len(out["1h_slide15m"]) == 8


def test_affected_windows_skip_unknown_zones():
    row = {
        "pickup_datetime": AT,
        "dropoff_datetime": AT + timedelta(minutes=10),
        "pu_location_id": 264,
        "do_location_id": 237,
    }
    out = affected_windows([row, {**row, "do_location_id": 265}])
    assert {zone for pairs in out.values() for zone, _ in pairs} == {237}


def test_trip_doc_has_offset_times():
    row = {k: None for k in ["trip_uid", "source", "record_version", "record_status"]}
    row |= {
        "pickup_datetime": AT,
        "dropoff_datetime": datetime(2023, 1, 1, 8),
        "ingested_at": None,
    }
    row |= {k: None for k in TRIP_FIELDS if k not in row}
    doc = trip_doc(row, "now")
    assert doc["pickup_datetime"] == "2023-09-01T08:00:00-04:00"
    assert doc["dropoff_datetime"] == "2023-01-01T08:00:00-05:00"


def test_window_sums_five_minute_cells():
    ms = int(AT.replace(tzinfo=NY).timestamp() * 1000)
    cells = {
        (1, AT): {"n": 2, "latest": ms, "revenue": 30.0, "fare_sum": 20.0, "fare_n": 2},
        (1, AT + timedelta(minutes=55)): {"n": 1, "latest": ms + 1, "fare_sum": 10.0, "fare_n": 1},
        (1, AT + timedelta(hours=1)): {"n": 5, "latest": ms + 2},  # ngoài cửa sổ
    }
    pick = window_stats(cells, 1, AT, timedelta(hours=1))
    drop = window_stats({}, 1, AT, timedelta(hours=1))
    assert (pick["n"], pick["latest"], pick["fare_n"]) == (3, ms + 1, 3)
    doc = demand_doc("1h_slide15m", 1, AT, pick, drop, "now", {1: ("EWR", "Newark Airport")})
    assert doc["_id"] == "1h_slide15m-1-202309010800"
    assert (doc["pickups"], doc["dropoffs"], doc["revenue"], doc["avg_fare"]) == (3, 0, 30.0, 10.0)
    assert doc["avg_distance"] is None  # không có chuyến is_valid_duration
    assert doc["window_end"] == "2023-09-01T09:00:00-04:00"
    assert doc["event_time"] == "2023-09-01T12:00:00.001000+00:00"


def test_names_prefix_isolates_test_runs():
    names = Names("t-")
    assert names.trips == "t-realtime-trips" and names.dlq_topic == "t-raw.dlq"
    assert names.topic_source["t-raw.curb.api"] == "curb"
    assert names.checkpoint("s2_speed_wm").endswith("/checkpoints/t-s2_speed_wm")


def _curb_line(trips: list[tuple[str, int, datetime, datetime]]) -> str:
    page = json.loads(curb_page("v3"))
    items = []
    for uid, version, pickup, updated in trips:
        item = copy.deepcopy(page["data"][0])
        item |= {"trip_id": uid, "version": version}
        item["updated_at"] = updated.replace(tzinfo=NY).isoformat()
        item["pickup"]["at"] = pickup.replace(tzinfo=NY).isoformat()
        item["dropoff"]["at"] = (pickup + timedelta(minutes=10)).replace(tzinfo=NY).isoformat()
        items.append(item)
    page["data"] = items
    return json.dumps(envelope("curb", json.dumps(page)))


def test_watermark_drops_late_trips_and_dedupes(spark, tmp_path):
    src, h = tmp_path / "src", lambda hour, minute=0: datetime(2023, 9, 1, hour, minute)
    src.mkdir()
    batches = [
        [
            ("A", 1, h(10), h(10, 20)),
            ("A", 1, h(10), h(10, 20)),  # bản lặp
            ("X", 1, datetime(2026, 6, 26), h(10, 30)),  # pickup rác ở tương lai
        ],
        [
            ("A", 2, h(10), h(11)),  # bản sửa trong watermark
            ("A", 1, h(10), h(10, 20)),  # lặp lại sau một micro-batch
        ],
        # Spark lọc dữ liệu muộn theo watermark của micro-batch trước: 10:30 - 1h
        [("B", 1, h(8), h(8, 20)), ("C", 1, h(10, 45), h(11))],
    ]
    for i, trips in enumerate(batches):
        path = src / f"part{i}.txt"
        path.write_text(_curb_line(trips) + "\n")
        os.utime(path, (1_000_000 + i, 1_000_000 + i))
    seen: list[tuple[int, str, int]] = []
    query = (
        trip_stream(spark.readStream.option("maxFilesPerTrigger", 1).text(str(src)), load_rules(),
                    "1 hour")
        .writeStream.foreachBatch(
            lambda df, i: seen.extend((i, r.trip_uid, r.record_version) for r in df.collect())
        )
        .option("checkpointLocation", str(tmp_path / "ckpt"))
        .trigger(availableNow=True)
        .start()
    )  # fmt: skip
    query.awaitTermination()
    assert sorted(seen) == [(0, "A", 1), (0, "X", 1), (1, "A", 2), (2, "C", 1)]
    dropped = sum(
        op["numRowsDroppedByWatermark"] for p in query.recentProgress for op in p["stateOperators"]
    )
    assert dropped == 1
