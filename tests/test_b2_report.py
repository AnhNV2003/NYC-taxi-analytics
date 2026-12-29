"""B2: kiểm tra mẫu số theo nguồn và kết quả DC6 theo tháng."""

from unittest.mock import Mock

from taxi.jobs import b3_gold as b3
from taxi.jobs import b4_publish as b4
from taxi.orchestration import batch


def test_monthly_sources(spark):
    silver = spark.createDataFrame(
        [
            (2023, 8, "curb", ["duplicate", "duplicate", "bad_distance"]),
            (2023, 8, "curb", []),
            (2023, 8, "mh", ["duplicate"]),
            (2023, 9, "curb", ["duplicate"]),
            (2023, 9, None, ["unknown_zone"]),
        ],
        "year int, month int, source string, dq_flags array<string>",
    )
    quarantine = spark.createDataFrame(
        [
            (2023, 8, "curb", "missing_required"),
            (2023, 8, "cmt", "invalid_cast"),
        ],
        "year int, month int, source string, reject_reason string",
    )
    result = b3.dq_monthly(silver, quarantine)
    frame = b4.to_es_frame(b4.VIEWS["dq_monthly"], result)
    b4.es_mapping(frame.schema)
    rows = frame.collect()
    by_key = {(r.month, r.source, r.flag): r for r in rows}
    # Năm nhóm cờ Silver và hai nhóm lý do cách ly.
    assert len(rows) == len(by_key) == 7
    assert by_key["2023-08-01", "curb", "bad_distance"].rows == 1
    a = by_key["2023-08-01", "curb", "duplicate"]
    b = by_key["2023-08-01", "mh", "duplicate"]
    assert (a.rows, a.total_rows, a.share) == (1, 3, 0.333333)
    assert (b.rows, b.total_rows, b.share) == (1, 1, 1.0)
    assert by_key["2023-09-01", "unknown", "unknown_zone"].rows == 1
    assert by_key["2023-08-01", "cmt", "quarantine:invalid_cast"].share == 1


def test_gold_without_quality_report(monkeypatch):
    spark = Mock()
    run = Mock()
    monkeypatch.setattr(batch.b3, "run", run)
    batch.gold(spark, "run/01", "2023-09-01")
    spark.read.parquet.assert_not_called()
    run.assert_called_once_with(spark, "run/01", b3.parse_cutoff("2023-09-01"), b3.DEFAULT_WEEKS)
