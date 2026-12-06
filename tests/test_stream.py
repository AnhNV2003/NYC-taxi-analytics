from datetime import datetime, timedelta

from taxi.jobs.stream import TRIP_FIELDS, affected_windows, floor_window, trip_doc


def test_floor_window():
    ts = datetime(2023, 9, 1, 8, 7, 59)
    assert floor_window(ts, timedelta(minutes=5)) == datetime(2023, 9, 1, 8, 5)
    assert floor_window(ts, timedelta(hours=1)) == datetime(2023, 9, 1, 8)


def test_affected_windows_cover_pickup_and_dropoff():
    row = {
        "pickup_datetime": datetime(2023, 9, 1, 8, 58),
        "dropoff_datetime": datetime(2023, 9, 1, 9, 3),
        "pu_location_id": 161,
        "do_location_id": 237,
    }
    out = affected_windows([row])
    assert out["5m"] == {(161, datetime(2023, 9, 1, 8, 55)), (237, datetime(2023, 9, 1, 9, 0))}
    assert out["1h"] == {(161, datetime(2023, 9, 1, 8)), (237, datetime(2023, 9, 1, 9))}


def test_trip_doc_has_offset_times():
    row = {k: None for k in ["trip_uid", "source", "record_version", "record_status"]}
    row |= {
        "pickup_datetime": datetime(2023, 9, 1, 8),
        "dropoff_datetime": datetime(2023, 1, 1, 8),
        "ingested_at": None,
    }
    row |= {k: None for k in TRIP_FIELDS if k not in row}
    doc = trip_doc(row, "now")
    assert doc["pickup_datetime"] == "2023-09-01T08:00:00-04:00"
    assert doc["dropoff_datetime"] == "2023-01-01T08:00:00-05:00"


def test_demand_docs_use_independent_quality_flags(monkeypatch):
    from taxi.jobs import stream

    at = datetime(2023, 9, 1, 8)
    sample = {
        "doc_count": 4,
        "demand_ok": {"doc_count": 1},
        "fare_ok": {"revenue": {"value": 20}, "avg_fare": {"value": 10}},
        "dur_ok": {"avg_distance": {"value": 2}, "avg_duration": {"value": 12}},
    }
    monkeypatch.setattr(stream, "_composite", lambda *args: [((1, at), sample)])
    doc = stream.demand_docs(None, {"1h": {(1, at)}}, "now", {1: ("borough", "zone")})[0]
    assert (doc["pickups"], doc["dropoffs"]) == (1, 1)
    assert (doc["revenue"], doc["avg_fare"], doc["avg_distance"]) == (20, 10, 2)
