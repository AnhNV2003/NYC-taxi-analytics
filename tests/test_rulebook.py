"""DC1: kiểm tra cấu hình, thứ tự thực thi và tính nhất quán batch/stream."""

import re
from datetime import datetime

import pytest
import yaml
from test_cleaning import trip

from taxi.cleaning import clean_trips, load_rules, split_quarantine
from taxi.schema import BASE_SCHEMA, add_derived


@pytest.fixture
def config():
    return {
        "version": "2.0.0",
        "purposes": ["fare", "tip"],
        "macros": {"limit": "0", "limit_high": "100"},
        "rules": [
            {
                "id": "correct_tip",
                "action": "fix",
                "when": "tip_amount < $limit",
                "set": {"tip_amount": "$limit"},
                "evidence": "Dữ liệu thử có tip âm",
            },
            {
                "id": "check_tip",
                "action": "flag",
                "when": "tip_amount = $limit OR tip_amount > $limit_high",
                "invalidates": ["tip"],
                "evidence": "Dữ liệu thử có tip bằng 0 hoặc vượt ngưỡng",
            },
        ],
        "external_flags": {"negative_amount": ["fare"]},
    }


def read_config(tmp_path, data):
    path = tmp_path / "rules.yaml"
    path.write_text(yaml.safe_dump(data, allow_unicode=True), encoding="utf-8")
    return load_rules(path)


@pytest.mark.parametrize(
    ("changes", "label"),
    [
        ({"version": " "}, "version"),
        ({"purposes": "fare"}, "purposes"),
        ({"purposes": ["tip", "tip"]}, "purposes"),
        ({"rules": []}, "rules"),
        ({"rules": [None]}, "rules[0]"),
        ({"external_flags": {"duplicate": ["typo"]}}, "external_flags.duplicate"),
        ({"external_flags": {"check_tip": ["tip"]}}, "check_tip"),
        ({"unknown": True}, "unknown"),
    ],
)
def test_invalid_config(tmp_path, config, changes, label):
    with pytest.raises(ValueError, match=re.escape(label)):
        read_config(tmp_path, config | changes)


@pytest.mark.parametrize(
    ("changes", "label"),
    [
        ({"id": "check_tip"}, "check_tip"),
        ({"action": "remove"}, "action"),
        ({"when": ""}, "when"),
        ({"when": "$missing > 0"}, "missing"),
        ({"set": {}}, "set"),
        ({"set": {"tip_amount": 0}}, "tip_amount"),
        ({"set": {"tip_amount": "$missing"}}, "missing"),
        ({"invalidates": ["tip"]}, "invalidates"),
        ({"action": "quarantine"}, "quarantine"),
        ({"evidence": None}, "evidence"),
        ({"invalidates_typo": ["fare"]}, "invalidates_typo"),
    ],
)
def test_invalid_rule(tmp_path, config, changes, label):
    config["rules"][0].update(changes)
    with pytest.raises(ValueError, match=label):
        read_config(tmp_path, config)


def test_missing_evidence(tmp_path, config):
    del config["rules"][1]["evidence"]
    with pytest.raises(ValueError, match="check_tip.evidence"):
        read_config(tmp_path, config)


def test_duplicate_yaml_key(tmp_path):
    path = tmp_path / "rules.yaml"
    path.write_text("version: '1'\nversion: '2'\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Trùng khóa"):
        load_rules(path)


def test_fix_only_matching_rows(spark, tmp_path, config):
    rb = read_config(tmp_path, config)
    assert rb.rules[0].evidence == config["rules"][0]["evidence"]
    df = spark.createDataFrame(
        [("active", -3.0), ("active", 5.0), ("active", None), (None, 6.0)],
        "record_status string, tip_amount double",
    )
    out = clean_trips(df, rb)
    fixed, unchanged, missing, inactive = out.collect()
    assert fixed.tip_amount == 0 and fixed.dq_flags == ["check_tip"]
    assert fixed.is_valid_fare and not fixed.is_valid_tip
    assert unchanged.tip_amount == 5 and unchanged.dq_flags == []
    assert missing.tip_amount is None and missing.dq_flags == []
    assert not inactive.is_valid_tip and not inactive.is_valid_fare
    assert fixed.dq_rule_version == "2.0.0"
    assert out.schema["tip_amount"].dataType == df.schema["tip_amount"].dataType


@pytest.mark.parametrize(
    "changes",
    [
        {"when": "tip_amount >"},
        {"when": "missing_column < 0"},
        {"when": "tip_amount + 1"},
        {"set": {"typo": "0"}},
        {"set": {"tip_amount": "missing_column"}},
    ],
)
def test_sql_error_identifies_rule(spark, tmp_path, config, changes):
    config["rules"][0].update(changes)
    with pytest.raises(ValueError, match="correct_tip"):
        clean_trips(spark.createDataFrame([], BASE_SCHEMA), read_config(tmp_path, config))


def test_fix_evaluates_all_assignments_on_original_row(spark, tmp_path, config):
    config["rules"] = config["rules"][:1]
    config["rules"][0]["set"] = {"tip_amount": "0", "total_amount": "total_amount - tip_amount"}
    config["external_flags"] = {}
    df = spark.createDataFrame(
        [("active", -3.0, 7.0)], ["record_status", "tip_amount", "total_amount"]
    )
    row = clean_trips(df, read_config(tmp_path, config)).first()
    assert (row.tip_amount, row.total_amount) == (0.0, 10.0)
    assert row.dq_flags == [] and row.is_valid_fare


def test_batch_matches_structured_streaming(spark, tmp_path):
    rows = [
        trip("normal"),
        trip("old", pickup=datetime(2017, 1, 2), airport_fee=None),
        trip("helix", vendor_id=7, minutes=0),
        trip("flag", trip_distance=0.0, payment_type=0),
        trip("reject", pickup=datetime(2098, 1, 1), pu_location_id=None),
    ]
    source = str(tmp_path / "input")
    output = str(tmp_path / "output")
    spark.createDataFrame(rows, BASE_SCHEMA).write.parquet(source)
    rb = load_rules()
    batch = clean_trips(add_derived(spark.read.schema(BASE_SCHEMA).parquet(source)), rb)
    stream = clean_trips(add_derived(spark.readStream.schema(BASE_SCHEMA).parquet(source)), rb)
    assert stream.isStreaming
    query = (
        stream.writeStream.format("parquet")
        .option("checkpointLocation", str(tmp_path / "checkpoint"))
        .trigger(availableNow=True)
        .start(output)
    )
    try:
        assert query.awaitTermination(90)
    finally:
        if query.isActive:
            query.stop()
    actual = spark.read.parquet(output)
    assert actual.orderBy("trip_uid").collect() == batch.orderBy("trip_uid").collect()
    clean, rejected = split_quarantine(actual)
    assert clean.count() == 4
    (reject,) = rejected.collect()
    assert reject.reject_reason == "missing_required"
    assert reject.dq_rule_version == rb.version
    assert all(not reject[f"is_valid_{p}"] for p in rb.purposes)
