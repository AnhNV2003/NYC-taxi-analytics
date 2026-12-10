from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from taxi.cleaning import clean_trips, load_rules, split_quarantine
from taxi.dedupe import dedupe_historical, latest_version
from taxi.schema import BASE_SCHEMA, add_derived

RULES = load_rules()


def trip(uid: str, **kw) -> dict:
    """Một chuyến hợp lệ năm 2023 (fare khớp mô hình giá), ghi đè trường bằng kw."""
    pickup = kw.pop("pickup", datetime(2023, 9, 1, 8, 0))
    minutes = kw.pop("minutes", 12)
    base = dict(
        trip_uid=uid,
        source="test",
        record_version=1,
        record_status="active",
        source_period="2023-09",
        vendor_id=2,
        pickup_datetime=pickup,
        dropoff_datetime=pickup + timedelta(minutes=minutes),
        passenger_count=1,
        trip_distance=2.0,
        ratecode_id=1,
        store_and_fwd_flag="N",
        pu_location_id=161,
        do_location_id=237,
        payment_type=1,
        fare_amount=13.61,
        extra=0.0,
        mta_tax=0.5,
        tip_amount=2.0,
        tolls_amount=0.0,
        improvement_surcharge=1.0,
        congestion_surcharge=2.5,
        airport_fee=0.0,
        cbd_congestion_fee=None,
    )
    base.update(kw)
    parts = ["fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount"]
    parts += ["improvement_surcharge", "congestion_surcharge", "airport_fee", "cbd_congestion_fee"]
    base.setdefault("total_amount", round(sum(base[p] or 0 for p in parts), 2))
    return base


def run(spark, rows):
    full = [{f.name: r.get(f.name) for f in BASE_SCHEMA.fields} for r in rows]
    df = add_derived(spark.createDataFrame(full, BASE_SCHEMA))
    return {r.trip_uid: r for r in clean_trips(df, RULES).collect()}


def test_rulebook_loads():
    assert RULES.version
    assert "duplicate" in RULES.flags_invalidating("demand")
    assert "bad_amount" in RULES.flags_invalidating("fare")
    assert "bad_amount" not in RULES.flags_invalidating("demand")


def test_clean_trip_is_valid_for_every_purpose(spark):
    r = run(spark, [trip("ok")])["ok"]
    assert r.dq_flags == [] and r.quarantine_reason is None
    assert r.is_valid_demand and r.is_valid_fare and r.is_valid_duration and r.is_valid_tip
    assert r.dq_rule_version == RULES.version


@pytest.mark.parametrize(
    "kw, flag, invalid",
    [
        (dict(trip_distance=0.0), "bad_distance", ["fare", "duration"]),
        (dict(trip_distance=150.0), "bad_distance", ["fare", "duration"]),
        (dict(minutes=0.5), "bad_duration", ["duration", "fare"]),
        (dict(minutes=300), "bad_duration", ["duration", "fare"]),
        (dict(trip_distance=30.0, minutes=15, fare_amount=80.0), "implausible_speed", ["duration"]),
        (dict(fare_amount=2000.0), "bad_amount", ["fare", "tip"]),
        (dict(tip_amount=20.0), "bad_amount", ["fare", "tip"]),
        (dict(total_amount=99.0), "inconsistent_total", ["fare"]),
        (dict(fare_amount=40.0), "fare_residual_outlier", []),
        (dict(passenger_count=0), "bad_passenger_count", []),
        (dict(pu_location_id=264), "unknown_zone", []),
        (dict(pickup=datetime(2023, 8, 31, 23, 50)), "out_of_period", []),
        (dict(congestion_surcharge=None), "missing_fee", ["fare"]),
    ],
)
def test_flags(spark, kw, flag, invalid):
    r = run(spark, [trip("x", **kw)])["x"]
    assert flag in r.dq_flags
    for purpose in ("demand", "fare", "duration", "tip"):
        assert getattr(r, f"is_valid_{purpose}") is (purpose not in invalid), purpose


def test_missing_meter_data(spark):
    r = run(spark, [trip("m", payment_type=0, passenger_count=None, ratecode_id=None)])["m"]
    assert "missing_meter_data" in r.dq_flags
    assert r.is_valid_demand and not r.is_valid_tip


def test_helix_no_dropoff_time(spark):
    r = run(spark, [trip("h", vendor_id=7, minutes=0)])["h"]
    assert "no_dropoff_time" in r.dq_flags and "bad_duration" not in r.dq_flags
    assert r.trip_duration_min is None and r.avg_speed_mph is None
    assert r.is_valid_demand and not r.is_valid_duration


def test_fee_not_effective_is_filled(spark):
    old = datetime(2017, 5, 1, 9, 0)
    r = run(
        spark,
        [
            trip(
                "f",
                pickup=old,
                source_period="2017-05",
                congestion_surcharge=None,
                airport_fee=None,
            )
        ],
    )["f"]
    assert r.congestion_surcharge == 0.0 and r.airport_fee == 0.0 and r.cbd_congestion_fee == 0.0
    assert "missing_fee" not in r.dq_flags


def test_airport_fee_recorded_from_2021_03_29(spark):
    # TLC chỉ ghi airport_fee từ 2021-03-29: trước đó null không phải lỗi
    before, after = datetime(2021, 3, 28, 23, 0), datetime(2021, 3, 29, 1, 0)
    rows = run(
        spark,
        [
            trip("b", pickup=before, source_period="2021-03", airport_fee=None),
            trip("a", pickup=after, source_period="2021-03", airport_fee=None),
        ],
    )
    assert rows["b"].airport_fee == 0.0 and "missing_fee" not in rows["b"].dq_flags
    assert "missing_fee" in rows["a"].dq_flags and not rows["a"].is_valid_fare


def test_quarantine(spark):
    rows = run(
        spark,
        [trip("bad", pickup=datetime(2001, 1, 1)), trip("nul", pu_location_id=None), trip("ok")],
    )
    assert rows["bad"].quarantine_reason == "pickup_out_of_range"
    assert rows["nul"].quarantine_reason == "missing_required"
    assert not rows["bad"].is_valid_demand
    full = [
        {f.name: r.get(f.name) for f in BASE_SCHEMA.fields}
        for r in [trip("bad", pickup=datetime(2001, 1, 1)), trip("ok")]
    ]
    clean, quarantine = split_quarantine(
        clean_trips(add_derived(spark.createDataFrame(full, BASE_SCHEMA)))
    )
    assert clean.count() == 1 and quarantine.first().reject_reason == "pickup_out_of_range"


def test_dedupe_and_void_pairs(spark):
    rows = [
        trip("a1"),
        trip("a2"),  # trùng chính xác a1
        trip("p1", fare_amount=20.0, total_amount=23.5, do_location_id=100),
        trip("n1", fare_amount=-20.0, total_amount=-23.5, tip_amount=0.0, do_location_id=100),
        trip("n2", fare_amount=-5.0, total_amount=-5.0, tip_amount=0.0, do_location_id=50),
    ]
    full = [{f.name: r.get(f.name) for f in BASE_SCHEMA.fields} for r in rows]
    df = dedupe_historical(add_derived(spark.createDataFrame(full, BASE_SCHEMA)))
    out = {r.trip_uid: r for r in clean_trips(df, RULES).collect()}
    assert "duplicate" in out["a2"].dq_flags and not out["a2"].is_valid_demand
    assert "duplicate" not in out["a1"].dq_flags and out["a1"].is_valid_demand
    assert out["p1"].record_status == "voided" and out["n1"].record_status == "voided"
    assert not out["p1"].is_valid_demand
    assert out["n2"].record_status == "active" and "negative_amount" in out["n2"].dq_flags
    assert out["n2"].is_valid_demand and not out["n2"].is_valid_fare


def test_latest_version(spark):
    rows = [
        trip("c", record_version=1),
        trip("c", record_version=3, fare_amount=15.0),
        trip("c", record_version=2),
    ]
    full = [{f.name: r.get(f.name) for f in BASE_SCHEMA.fields} for r in rows]
    out = latest_version(spark.createDataFrame(full, BASE_SCHEMA)).collect()
    assert len(out) == 1 and out[0].record_version == 3 and out[0].fare_amount == 15.0


def test_cmt_fees_bundled_in_extra_is_consistent(spark):
    # CMT ghi extra = 1.0 + 2.5 (congestion) và không cộng lại congestion vào total
    r = run(spark, [trip("cmt", vendor_id=1, extra=3.5, total_amount=20.61)])["cmt"]
    assert "inconsistent_total" not in r.dq_flags
