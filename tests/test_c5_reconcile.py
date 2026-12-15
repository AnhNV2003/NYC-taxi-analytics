from __future__ import annotations

import json
from datetime import datetime

from test_adapters import envelope, portal_html, synthetic_records

from simulator import formats
from taxi.adapters.spark import parse_values
from taxi.jobs.c5_reconcile import failing, portal_report, to_docs, trip_report

HOUR = datetime(2023, 11, 20, 8)
CUTOFF = datetime(2023, 11, 20, 10)


def _curb(records: list[dict]) -> str:
    page = {"api_version": "v2", "data": [formats.curb_item(r, "v2") for r in records]}
    return json.dumps(envelope("curb", json.dumps(page)))


def _truth(spark):
    def row(uid, version=1, available=HOUR, final_at=HOUR, corrupt=False):
        return (uid, "curb", version, "completed", available, final_at, corrupt)

    rows = [
        row("A"),
        row("B", version=2, final_at=datetime(2023, 11, 20, 9)),
        row("C", corrupt=True),
        row("D"),
        row("E", available=datetime(2023, 11, 20, 11)),  # sau cutoff: chưa tính
    ]
    schema = (
        "trip_uid string, source string, final_version int, final_status string, "
        "first_available_at timestamp, final_available_at timestamp, any_corrupt boolean"
    )
    return spark.createDataFrame(rows, schema)


def test_trip_report(spark):
    base = synthetic_records()[0]
    a, b, x = (base | {"trip_uid": u, "rec_key": u} for u in ("A", "B", "X"))
    c = base | {"trip_uid": "202311-000000777", "rec_key": "c", "corrupt": True}
    values = [_curb([a, b, c]), _curb([a, x])]  # A bị gửi lại (restart), X không có trong truth
    parsed = parse_values(spark.createDataFrame([(v,) for v in values], "value string"))
    truth = _truth(spark).replace("C", "202311-000000777", subset=["trip_uid"])
    rows = {
        (r["hour"], r["source"]): r.asDict() for r in trip_report(parsed, truth, CUTOFF).collect()
    }
    got = rows[(HOUR, "curb")]
    assert {k: got[k] for k in ("expected", "crawled", "missing", "duplicates")} == {
        "expected": 4,
        "crawled": 2,
        "missing": 1,
        "duplicates": 1,
    }
    assert got["wrong_final_version"] == 1 and got["corrupt_in_dlq"] == 1
    # X nhóm theo giờ đón
    extra = [r for r in rows.values() if r["extra"]]
    assert len(extra) == 1 and extra[0]["extra"] == 1

    docs = to_docs(list(rows.values()), CUTOFF, CUTOFF)
    assert [d["id"] for d in failing(docs)] == ["20231120T08-curb"]
    assert docs[-1]["hour"].endswith("-05:00")


def test_missing_inside_reported_gap_is_explained(spark):
    base = synthetic_records()[0]
    a = base | {"trip_uid": "A", "rec_key": "A"}
    parsed = parse_values(spark.createDataFrame([(_curb([a]),)], "value string"))
    gaps = spark.createDataFrame(
        [("curb", datetime(2023, 11, 20, 7), datetime(2023, 11, 20, 9)), ("mh", HOUR, CUTOFF)],
        "source string, gap_start timestamp, gap_end timestamp",
    )
    rows = trip_report(parsed, _truth(spark), CUTOFF, gaps=gaps).collect()
    got = {r["hour"]: r for r in rows if r["source"] == "curb"}[HOUR]
    # B, C, D mất nhưng nằm trong khoảng curb đã báo; khoảng của nguồn khác không tính
    assert (got["missing"], got["missing_in_gap"]) == (0, 3)
    docs = to_docs([r.asDict() for r in rows], CUTOFF, CUTOFF)
    assert failing(docs) == []


def test_portal_report(spark):
    hour = datetime(2025, 3, 1, 14)  # giờ trong portal_html
    page = json.dumps(envelope("portal", portal_html(1), page=1))
    parsed = parse_values(spark.createDataFrame([(page,)], "value string"))
    truth = spark.createDataFrame(
        [
            (hour, 132, 1234, 45678.9, 30.25, 5.5),
            (hour, 161, 87, 1234.5, 12.0, 0.1),
            (hour, 200, 3, 30.0, 8.0, 0.0),
        ],
        "hour timestamp, zone int, trips long, revenue double, avg_fare double, avg_tip double",
    )
    got = portal_report(parsed, truth, datetime(2025, 3, 1, 16)).first().asDict()
    assert got["source"] == "portal"
    assert {k: got[k] for k in ("expected", "crawled", "missing", "extra", "mismatch")} == {
        "expected": 3,
        "crawled": 2,
        "missing": 1,
        "extra": 0,
        "mismatch": 1,  # avg_tip zone 161 lệch
    }
