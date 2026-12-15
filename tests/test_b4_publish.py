from __future__ import annotations

from datetime import date, datetime

from taxi.jobs.b4_publish import (
    VIEWS,
    alias_actions,
    build_action,
    doc_meta,
    es_mapping,
    es_schema,
    index_name,
    stale_indices,
    to_es_frame,
)

CUTOFF = "2023-09-01T00:00:00-04:00"


def test_index_name_is_valid_for_airflow_run_id():
    name = index_name("daily_kpi", "manual__2026-12-06T12:00:00+00:00")
    assert name == "batch-daily_kpi-rmanual__2026-12-06t12-00-00-00-00"
    assert index_name("od_daily", "B3-20261206") == "batch-od_daily-rb3-20261206"


def test_alias_actions_swap_in_one_call():
    actions = alias_actions("batch-x", "batch-x-r2", ["batch-x-r1", "batch-x-r0"])
    assert actions == [
        {"remove": {"index": "batch-x-r0", "alias": "batch-x"}},
        {"remove": {"index": "batch-x-r1", "alias": "batch-x"}},
        {"add": {"index": "batch-x-r2", "alias": "batch-x"}},
    ]
    assert alias_actions("batch-x", "batch-x-r1", []) == [
        {"add": {"index": "batch-x-r1", "alias": "batch-x"}}
    ]


def test_stale_indices_keeps_newest_versions():
    created = {"r1": 1, "r2": 2, "r3": 3, "r4": 4}
    assert stale_indices(created, 2, {"r4"}) == ["r2", "r1"]
    assert stale_indices(created, 2, {"r1"}) == ["r2"]
    assert stale_indices({"r1": 1}, 2, set()) == []


def zone_hour_frame(spark):
    rows = [(161, "Manhattan", "Midtown Center", datetime(2023, 8, 1, 8), datetime(2023, 8, 1, 9),
             5, 3, 90.5, 13.0, 2.1, 12.5)]  # fmt: skip
    schema = (
        "zone_id int, borough string, zone_name string, window_start timestamp,"
        " window_end timestamp, pickups long, dropoffs long, revenue double, avg_fare double,"
        " avg_distance double, avg_duration_min double"
    )
    return spark.createDataFrame(rows, schema)


def test_zone_doc_follows_shared_convention(spark):
    spec = VIEWS["zone_hourly_demand"]
    row = to_es_frame(spec, zone_hour_frame(spark)).first().asDict()
    action = build_action(spec, row, "batch-zone_hourly_demand-r1", doc_meta(spec, "r1", CUTOFF))
    doc = action["_source"]
    assert action["_id"] == "161|2023-08-01T08:00:00-04:00"
    assert doc["window_start"] == "2023-08-01T08:00:00-04:00"
    assert doc["window_end"] == "2023-08-01T09:00:00-04:00"
    assert doc["zone_id"] == 161 and doc["pickups"] == 5 and doc["revenue"] == 90.5
    assert (doc["layer"], doc["grain"], doc["run_id"], doc["batch_cutoff"]) == (
        "batch",
        "1h",
        "r1",
        CUTOFF,
    )


def test_daily_view_gets_window_and_mapping(spark):
    spec = VIEWS["daily_kpi"]
    df = spark.createDataFrame(
        [(date(2023, 1, 15), 10, None)], "date date, trips long, tip_pct double"
    )
    row = to_es_frame(spec, df).first().asDict()
    assert row["date"] == "2023-01-15"
    assert row["window_start"] == "2023-01-15T00:00:00-05:00"
    assert row["window_end"] == "2023-01-16T00:00:00-05:00"
    action = build_action(spec, row, "i", doc_meta(spec, "r1", CUTOFF))
    assert "tip_pct" not in action["_source"]  # null thì bỏ
    props = es_mapping(es_schema(spec, df))["properties"]
    assert props["date"] == {"type": "date"} and props["window_start"] == {"type": "date"}
    assert props["trips"] == {"type": "long"} and props["run_id"] == {"type": "keyword"}


def test_mapping_is_strict_and_typed(spark):
    mapping = es_mapping(zone_hour_frame(spark).schema)
    assert mapping["dynamic"] == "strict"
    props = mapping["properties"]
    assert props["zone_id"] == {"type": "integer"} and props["borough"] == {"type": "keyword"}
    assert props["window_start"] == {"type": "date"} and props["batch_cutoff"] == {"type": "date"}
    assert set(props) >= {"layer", "grain", "run_id"}


def test_non_zone_views_have_no_grain():
    assert "grain" not in doc_meta(VIEWS["monthly_trend"], "r1", CUTOFF)


def test_enriched_columns_are_mapped(spark):
    df = spark.createDataFrame(
        [(1, True, None, 3)], "zone_id int, is_holiday boolean, holiday string, weather_code int"
    )
    props = es_mapping(df.schema)["properties"]
    assert props["is_holiday"] == {"type": "boolean"} and props["holiday"] == {"type": "keyword"}
