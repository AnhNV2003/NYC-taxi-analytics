from __future__ import annotations

from datetime import datetime

from test_cleaning import trip

from taxi.cleaning import load_rules, split_quarantine
from taxi.jobs.b1_silver import (
    is_up_to_date,
    prepare_crawl,
    process_frame,
    with_period,
    write_partitions,
)
from taxi.schema import BASE_SCHEMA

RULES = load_rules()


def frame(spark, rows):
    full = [{f.name: r.get(f.name) for f in BASE_SCHEMA.fields} for r in rows]
    return spark.createDataFrame(full, BASE_SCHEMA)


def test_process_frame_splits_every_row_once(spark):
    rows = [trip("ok"), trip("dup"), trip("bad", pickup=datetime(2001, 1, 1))]
    clean, quarantine = process_frame(frame(spark, rows), RULES)
    out = {r.trip_uid: r for r in clean.collect()}
    assert set(out) == {"ok", "dup"} and quarantine.first().reject_reason == "pickup_out_of_range"
    # trùng chính xác: một bản bị gắn cờ, không bị xoá
    assert sorted("duplicate" in r.dq_flags for r in out.values()) == [False, True]
    assert {"reject_reason", "source_file", "source_row"} <= set(quarantine.columns)


def test_with_period_uses_source_month_not_pickup(spark):
    df = frame(spark, [trip("late", pickup=datetime(2023, 8, 31, 23, 50), source_period="2023-09")])
    clean, _ = process_frame(df, RULES)
    r = with_period(clean, "2023-09", "run-1").first()
    assert (r.year, r.month, r.batch_run_id) == (2023, 9, "run-1")
    assert "out_of_period" in r.dq_flags


def test_write_partitions_is_idempotent(spark, tmp_path):
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    path = str(tmp_path / "silver")
    aug = with_period(process_frame(frame(spark, [trip("a")]), RULES)[0], "2023-08", "r1")
    sep_rows = [trip("b"), trip("c", do_location_id=1)]
    sep = with_period(process_frame(frame(spark, sep_rows), RULES)[0], "2023-09", "r1")
    write_partitions(aug, path, 1)
    write_partitions(sep, path, 2)
    write_partitions(sep, path, 2)  # chạy lại: không nhân đôi, không đụng tháng khác
    out = spark.read.parquet(path)
    assert out.count() == 3
    assert {(r.month, r.n) for r in out.groupBy("month").count().toDF("month", "n").collect()} == {
        (8, 1),
        (9, 2),
    }


def test_is_up_to_date():
    m = {"dq_rule_version": "1.0.0", "rows_bronze": 10, "rows_silver": 9, "rows_quarantine": 1}
    assert is_up_to_date(m, "1.0.0", 10, 9, 1)
    assert not is_up_to_date(m, "1.1.0", 10, 9, 1)
    assert not is_up_to_date(m, "1.0.0", 10, 8, 1)
    assert not is_up_to_date(None, "1.0.0", 10, 9, 1)


def test_prepare_crawl_keeps_latest_version_and_month(spark):
    rows = [
        trip("c1", source_period=None, record_version=1),
        trip("c1", source_period=None, record_version=2, fare_amount=15.0),
        trip("c2", source_period=None, pickup=datetime(2023, 10, 5, 9, 0)),
        # pickup trước SIM_START: vẫn vào partition SIM_START, không chạm partition lịch sử
        trip("c3", source_period=None, pickup=datetime(2023, 8, 31, 23, 55)),
        trip("c4", source_period=None, record_status="voided", record_version=2),
        trip("c5", source_period=None, pickup=datetime(2030, 1, 1)),
    ]
    full = prepare_crawl(frame(spark, rows), "crawl-1", RULES, sim_start="2023-09-01")
    clean, quarantine = split_quarantine(full)
    out = {r.trip_uid: r for r in clean.collect()}
    assert set(out) == {"c1", "c2", "c3", "c4"}
    assert out["c1"].record_version == 2 and out["c1"].fare_amount == 15.0
    assert (out["c2"].year, out["c2"].month) == (2023, 10)
    assert (out["c3"].year, out["c3"].month) == (2023, 9)
    assert not out["c4"].is_valid_demand
    assert quarantine.first().trip_uid == "c5"
    assert {r.batch_run_id for r in out.values()} == {"crawl-1"}


def test_prepare_crawl_cutoff(spark):
    rows = [trip("a"), trip("b", pickup=datetime(2023, 9, 2, 10, 0))]
    full = prepare_crawl(frame(spark, rows), "r", RULES, cutoff="2023-09-02 00:00:00")
    assert [r.trip_uid for r in full.collect()] == ["a"]
