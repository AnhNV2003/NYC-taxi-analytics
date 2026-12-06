from __future__ import annotations

import base64
import gzip
import json
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

from simulator import formats
from taxi.adapters import TRIP_COLUMNS, parse_envelope

FIXTURES = Path(__file__).parent / "fixtures" / "sources"
CRAWLED_AT = "2023-09-01T04:30:00Z"  # = 00:30 giờ New York


def envelope(source: str, payload: str | bytes, **extra) -> dict:
    binary = isinstance(payload, bytes)
    return {
        "source": source,
        "crawler_id": "test",
        "crawled_at": CRAWLED_AT,
        "request": {"url": f"http://sim/{source}", "status": 200, "headers": {}},
        "content_type": "application/gzip" if binary else "text/plain",
        "payload_encoding": "base64" if binary else "utf-8",
        "payload": base64.b64encode(payload).decode() if binary else payload,
        **extra,
    }


def curb_page(version: str) -> str:
    return (FIXTURES / "curb" / f"page_{version}.json").read_text()


def cmt_text() -> str:
    raw = (FIXTURES / "cmt" / "cmt_trips_sample.csv.gz").read_bytes()
    return gzip.decompress(raw).decode("utf-8")


def cmt_env(data: bytes) -> dict:
    return envelope("cmt", gzip.compress(data), file_name="cmt_trips_sample.csv.gz", revision=1)


def mh_lines() -> list[str]:
    return (FIXTURES / "mh" / "events.txt").read_text().splitlines()


def mh_env(line: str, event: str = "trip") -> dict:
    return envelope("mh", line, event_id="1", event=event)


def test_trip_columns_match_base_schema():
    from taxi.schema import BASE_COLUMNS

    assert TRIP_COLUMNS == BASE_COLUMNS


# ---------------------------------------------------------------- G1 Curb
def test_curb_v2_page():
    res = parse_envelope(envelope("curb", curb_page("v2")))
    assert len(res.trips) == 8 and len(res.errors) == 1 and res.portal_rows == []
    assert all(list(t) == TRIP_COLUMNS for t in res.trips)
    first = res.trips[0]
    assert first["trip_uid"] == "202309-001250266"
    assert first["source"] == "curb" and first["vendor_id"] == 2
    assert first["pickup_datetime"] == datetime(2009, 1, 1, 0, 2, 43)  # -05:00 mùa đông
    assert first["fare_amount"] == -3.0 and first["total_amount"] == -4.5
    assert first["store_and_fwd_flag"] == "N" and first["cbd_congestion_fee"] is None
    assert first["ingested_at"] == datetime(2023, 9, 1, 0, 30)
    assert first["source_file"] == "http://sim/curb" and first["source_period"] is None
    by_id = {t["trip_uid"]: t for t in res.trips}
    assert by_id["202309-000001192"]["passenger_count"] == 5  # "5" -> 5
    assert by_id["202309-000070438"]["trip_distance"] == 6.46  # "6.46" -> 6.46
    voided = by_id["202309-000002108"]
    assert (voided["record_version"], voided["record_status"]) == (2, "voided")
    assert voided["updated_at"] == datetime(2023, 9, 1, 2, 12, 51)
    assert [t["source_row"] for t in res.trips] == [0, 1, 2, 3, 4, 5, 6, 7]
    err = res.errors[0]
    assert err["reason"] == "invalid_value" and "zone_id" in err["detail"]
    assert err["source"] == "curb" and err["request_url"] == "http://sim/curb"
    assert err["crawled_at"] == CRAWLED_AT and '"202309-000001490"' in err["excerpt"]
    assert set(err) == {"source", "reason", "detail", "excerpt", "crawled_at", "request_url"}


def test_curb_v3_matches_v2():
    v2 = parse_envelope(envelope("curb", curb_page("v2"))).trips
    v3 = parse_envelope(envelope("curb", curb_page("v3"))).trips
    assert v2 == v3  # cbd_fee_cents của fixture đều null

    page = json.loads(curb_page("v3"))
    page["data"][0]["charges"]["cbd_fee_cents"] = 75
    page["data"][0]["pickup"]["at"] = "2023-09-01T00:15:37-04:00"
    trip = parse_envelope(envelope("curb", json.dumps(page))).trips[0]
    assert trip["cbd_congestion_fee"] == 0.75
    assert trip["pickup_datetime"] == datetime(2023, 9, 1, 0, 15, 37)


def test_curb_bad_pages():
    page = json.loads(curb_page("v2"))
    page["api_version"] = "v9"
    res = parse_envelope(envelope("curb", json.dumps(page)))
    assert res.trips == [] and [e["reason"] for e in res.errors] == ["unknown_api_version"]

    res = parse_envelope(envelope("curb", curb_page("v2")[:500]))
    assert res.trips == [] and [e["reason"] for e in res.errors] == ["invalid_json"]
    assert len(res.errors[0]["excerpt"]) == 300

    page = json.loads(curb_page("v2"))
    del page["data"][1]["trip_id"]
    page["data"][2]["passengers"] = "N/A"
    page["data"][3]["store_and_forward"] = "true"
    res = parse_envelope(envelope("curb", json.dumps(page)))
    assert len(res.trips) == 7 and len(res.errors) == 2
    assert res.errors[0] == res.errors[0] | {"reason": "missing_field", "detail": "trip_uid"}
    assert res.trips[1]["passenger_count"] is None
    assert res.trips[2]["store_and_fwd_flag"] == "Y"


# ---------------------------------------------------------------- G2 CMT
def test_cmt_file():
    res = parse_envelope(cmt_env(cmt_text().encode()))
    assert len(res.trips) == 8 and len(res.errors) == 1
    assert all(list(t) == TRIP_COLUMNS for t in res.trips)
    first = res.trips[0]
    assert first["trip_uid"] == "202309-000000016" and first["vendor_id"] == 1
    assert first["pickup_datetime"] == datetime(2023, 9, 1, 0, 6, 32)
    assert first["store_and_fwd_flag"] == "Y" and first["fare_amount"] == 3.0
    assert first["cbd_congestion_fee"] is None and first["source_file"] == "cmt_trips_sample.csv.gz"
    assert res.trips[2]["trip_distance"] == 1.3  # 2.092 km
    voided = next(t for t in res.trips if t["trip_uid"] == "202309-000004910")
    assert (voided["record_version"], voided["record_status"]) == (2, "voided")
    assert voided["updated_at"] == datetime(2023, 9, 1, 7, 15, 13)
    err = res.errors[0]
    assert err["reason"] == "column_count" and err["excerpt"].startswith("202309-000000266,1,")
    rows = [t["source_row"] for t in res.trips]
    assert rows == sorted(rows) and rows[0] == 0


def test_cmt_bom_and_latin1():
    text = cmt_text()
    expected = parse_envelope(cmt_env(text.encode())).trips
    assert parse_envelope(cmt_env(("﻿" + text).encode())).trips == expected
    assert parse_envelope(cmt_env(text.encode("latin-1"))).trips == expected


def test_cmt_bad_payloads():
    res = parse_envelope(envelope("cmt", b"not gzip", file_name="x.csv.gz"))
    assert res.trips == [] and [e["reason"] for e in res.errors] == ["invalid_payload"]

    lines = cmt_text().splitlines()
    lines[1] = lines[1].replace(",161,161,", ",??,161,", 1)
    res = parse_envelope(cmt_env("\r\n".join(lines).encode()))
    assert len(res.trips) == 7 and {e["reason"] for e in res.errors} == {
        "invalid_value",
        "column_count",
    }


# ---------------------------------------------------------------- G3 Myle / Helix
def test_mh_events():
    results = [parse_envelope(mh_env(line)) for line in mh_lines()]
    trips = [t for r in results for t in r.trips]
    assert len(trips) == 8 and not any(r.errors for r in results)
    myle, helix = trips[0], trips[5]
    assert myle["vendor_id"] == 6 and helix["vendor_id"] == 7
    assert myle["trip_uid"] == helix["trip_uid"] == "202309-002706579"
    keys = ["pickup_datetime", "dropoff_datetime", "updated_at", "pu_location_id", "fare_amount"]
    assert {k: myle[k] for k in keys} == {k: helix[k] for k in keys}
    assert myle["pickup_datetime"] == datetime(2023, 9, 1, 1, 9, 58)
    assert myle["passenger_count"] is None and helix["passenger_count"] is None  # "", "N/A"
    assert myle["ratecode_id"] is None and myle["congestion_surcharge"] is None
    assert myle["improvement_surcharge"] == 0.3 and helix["total_amount"] == 61.0
    assert myle["source_row"] == 0 and myle["source"] == "mh"


def test_mh_corrupt_and_other_events():
    myle, helix = mh_lines()[0], mh_lines()[-1]
    for bad, reason in ((myle[:-12], "invalid_xml"), (helix[:-7], "invalid_json")):
        res = parse_envelope(mh_env(bad))
        assert res.trips == [] and [e["reason"] for e in res.errors] == [reason]
    res = parse_envelope(mh_env(myle.replace('zone="265"', 'zone="None"')))
    assert [e["reason"] for e in res.errors] == ["missing_field"]
    res = parse_envelope(mh_env("ping"))
    assert [e["reason"] for e in res.errors] == ["unknown_format"]
    res = parse_envelope(mh_env('{"ok":1}', event="heartbeat"))
    assert res.trips == [] and res.errors == []


# ---------------------------------------------------------------- G4 portal
HOUR = datetime(2025, 3, 1, 14)


def portal_html(layout: int) -> str:
    rows = pd.DataFrame(
        {
            "zone": [132, 161],
            "trips": [1234, 87],
            "revenue": [45678.9, 1234.5],
            "avg_fare": [30.25, 12.0],
            "avg_tip": [5.5, 0.0],
        }
    )
    recent = pd.DataFrame(
        {
            "dropoff_datetime": [HOUR],
            "pu_location_id": [1],
            "do_location_id": [2],
            "total_amount": [9.99],
        }
    )
    return formats.portal_page(HOUR, rows, recent, 2, 3, layout)


@pytest.mark.parametrize("layout", [1, 2])
def test_portal_layouts(layout):
    res = parse_envelope(envelope("portal", portal_html(layout), page=2, hour=None))
    assert res.trips == [] and res.errors == []
    assert res.portal_rows == [
        {
            "hour": HOUR,
            "zone": 132,
            "trips": 1200,
            "revenue": 45678.9,
            "avg_fare": 30.25,
            "avg_tip": 5.5,
            "layout": layout,
            "page": 2,
        },
        {
            "hour": HOUR,
            "zone": 161,
            "trips": 87,
            "revenue": 1234.5,
            "avg_fare": 12.0,
            "avg_tip": 0.0,
            "layout": layout,
            "page": 2,
        },
    ]
    # không có `page` trong envelope: lấy trang hiện tại từ phân trang
    res = parse_envelope(envelope("portal", portal_html(layout)))
    assert {r["page"] for r in res.portal_rows} == {2}


@pytest.mark.parametrize("layout", [1, 2])
def test_portal_fixtures(layout):
    html = (FIXTURES / f"portal_layout{layout}.html").read_text()
    res = parse_envelope(envelope("portal", html, page=1, hour="2008-12-31T23:00"))
    assert res.errors == [] and res.portal_rows == []  # giờ này trống


def test_portal_bad_pages():
    res = parse_envelope(envelope("portal", "<html><body>maintenance</body></html>", page=1))
    assert [e["reason"] for e in res.errors] == ["unknown_layout"]
    html = portal_html(1).replace("data-zone='132'>132<", "data-zone='132'>??<")
    res = parse_envelope(envelope("portal", html, page=1))
    assert [r["zone"] for r in res.portal_rows] == [161]
    assert [e["reason"] for e in res.errors] == ["invalid_value"]


# ---------------------------------------------------------------- envelope
def test_bad_envelopes():
    assert parse_envelope([]).errors[0]["reason"] == "invalid_envelope"
    assert parse_envelope(envelope("yellow", "{}")).errors[0]["reason"] == "unknown_source"
    env = envelope("cmt", b"x") | {"payload": "%%%"}
    assert parse_envelope(env).errors[0]["reason"] == "invalid_payload"


# ---------------------------------------------------------------- round-trip với simulator
def synthetic_records() -> list[dict]:
    base = {
        "updated_at": pd.Timestamp("2023-11-20 08:40:00"),
        "pickup_datetime": pd.Timestamp("2023-11-20 08:15:37"),
        "dropoff_datetime": pd.Timestamp("2023-11-20 08:39:59"),
        "passenger_count": 2.0,
        "trip_distance": 7.33,
        "ratecode_id": 1.0,
        "store_and_fwd_flag": "N",
        "pu_location_id": 132,
        "do_location_id": 48,
        "payment_type": 1,
        "fare_amount": 31.7,
        "extra": 1.0,
        "mta_tax": 0.5,
        "tip_amount": 7.95,
        "tolls_amount": 6.94,
        "improvement_surcharge": 1.0,
        "total_amount": 51.34,
        "congestion_surcharge": 2.5,
        "airport_fee": 1.75,
        "cbd_congestion_fee": 0.75,
        "request_source": None,
        "corrupt": False,
    }
    records = []
    for i, (version, status, vendor) in enumerate(
        [(1, "completed", 2), (3, "voided", 1), (2, "completed", 6), (1, "completed", 7)]
    ):
        uid = f"202311-00000000{i}"
        records.append(
            base
            | {
                "trip_uid": uid,
                "version": version,
                "status": status,
                "vendor_id": vendor,
                "rec_key": f"{uid}.{version}",
                # mùa hè (-04:00) xen mùa đông (-05:00)
                "pickup_datetime": base["pickup_datetime"] - pd.DateOffset(months=4 * (i % 2)),
                "dropoff_datetime": base["dropoff_datetime"] - pd.DateOffset(months=4 * (i % 2)),
            }
        )
    return records


def assert_same(trip: dict, rec: dict) -> None:
    assert trip["trip_uid"] == rec["trip_uid"]
    assert trip["record_version"] == rec["version"]
    assert trip["record_status"] == ("voided" if rec["status"] == "voided" else "active")
    assert trip["vendor_id"] == rec["vendor_id"]
    for name in ("pickup_datetime", "dropoff_datetime", "updated_at"):
        assert trip[name] == rec[name].to_pydatetime(), name
    for name in ("pu_location_id", "do_location_id", "payment_type"):
        assert trip[name] == rec[name], name
    for name in ("fare_amount", "tip_amount", "total_amount", "tolls_amount", "airport_fee"):
        assert trip[name] == pytest.approx(rec[name]), name
    assert trip["trip_distance"] == pytest.approx(rec["trip_distance"], abs=0.01)
    assert trip["passenger_count"] in (None, int(rec["passenger_count"]))
    assert trip["store_and_fwd_flag"] in (None, rec["store_and_fwd_flag"])


@pytest.mark.parametrize("version", ["v2", "v3"])
def test_roundtrip_curb(version):
    records = synthetic_records()
    page = {"api_version": version, "data": [formats.curb_item(r, version) for r in records]}
    res = parse_envelope(envelope("curb", json.dumps(page)))
    assert len(res.trips) == len(records) and res.errors == []
    for trip, rec in zip(res.trips, records, strict=True):
        assert_same(trip, rec)
        assert trip["cbd_congestion_fee"] == (0.75 if version == "v3" else None)


def test_roundtrip_cmt():
    records = synthetic_records()
    records[1] |= {"corrupt": True}
    raw = formats.cmt_csv(pd.DataFrame(records), "roundtrip")
    res = parse_envelope(envelope("cmt", raw, file_name="f.csv.gz"))
    good = [r for r in records if not r["corrupt"]]
    assert len(res.trips) == len(good) and [e["reason"] for e in res.errors] == ["column_count"]
    for trip, rec in zip(res.trips, good, strict=True):
        assert_same(trip, rec | {"vendor_id": 1})
        assert trip["cbd_congestion_fee"] == 0.75


def test_roundtrip_mh():
    for rec in synthetic_records()[2:]:
        res = parse_envelope(mh_env(formats.mh_trip_event(rec)))
        assert res.errors == []
        assert_same(res.trips[0], rec)
        res = parse_envelope(mh_env(formats.mh_trip_event(rec | {"corrupt": True})))
        assert res.trips == [] and len(res.errors) == 1
