from __future__ import annotations

import json
from datetime import datetime

from pyspark.sql import functions as F
from test_adapters import cmt_env, cmt_text, curb_page, envelope, mh_env, mh_lines, portal_html

from taxi.adapters.spark import dlq_of, parse_values, portal_of, trips_of
from taxi.cleaning import clean_trips
from taxi.schema import BASE_SCHEMA, add_derived


def _values() -> list[str]:
    page = json.loads(curb_page("v3"))
    page["data"][0]["pickup"]["at"] = "2023-09-01T00:15:37-04:00"
    page["data"][0]["dropoff"]["at"] = "2023-09-01T00:30:00-04:00"
    envs = [
        envelope("curb", json.dumps(page)),
        cmt_env(cmt_text().encode("latin-1")),
        mh_env(mh_lines()[0]),
        mh_env(mh_lines()[-1]),
        envelope("portal", portal_html(2), page=1),
    ]
    return [json.dumps(e) for e in envs] + ["not json"]


def test_parse_values(spark):
    df = spark.createDataFrame([(v,) for v in _values()], "value string")
    # Kafka trả value dạng binary
    parsed = parse_values(df.select(F.col("value").cast("binary").alias("value"))).cache()
    counts = {r["kind"]: r["count"] for r in parsed.groupBy("kind").count().collect()}
    assert counts == {"trip": 8 + 8 + 2, "error": 1 + 1 + 1, "portal": 2}

    trips = trips_of(parsed)
    assert trips.schema == BASE_SCHEMA
    first = trips.where(F.col("trip_uid") == "202309-001250266").collect()
    # session timezone = America/New_York
    assert first[0]["pickup_datetime"] == datetime(2023, 9, 1, 0, 15, 37)
    assert first[0]["ingested_at"] == datetime(2023, 9, 1, 0, 30)
    winter = trips.where(F.col("trip_uid") == "202309-001366103").first()
    assert winter["pickup_datetime"] == datetime(2008, 12, 31, 15, 5, 4)
    assert trips.where("pickup_datetime = TIMESTAMP'2023-09-01 00:15:37'").count() == 1

    dlq = {r["reason"] for r in dlq_of(parsed).collect()}
    assert dlq == {"invalid_value", "column_count", "invalid_envelope"}
    portal = portal_of(parsed).orderBy("zone").collect()
    assert [(r["zone"], r["trips"], r["layout"]) for r in portal] == [(132, 1200, 2), (161, 87, 2)]
    assert portal[0]["hour"] == datetime(2025, 3, 1, 14)

    cleaned = clean_trips(add_derived(trips))
    assert cleaned.count() == 18
    assert cleaned.where("quarantine_reason IS NULL").count() > 0
    parsed.unpersist()
