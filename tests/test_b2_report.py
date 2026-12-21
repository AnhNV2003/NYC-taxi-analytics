"""B2: kiểm tra mẫu số theo nguồn và kết quả DC6 theo tháng."""

from unittest.mock import Mock

from taxi.jobs import b3_gold as b3
from taxi.jobs import b4_publish as b4
from taxi.jobs import dq_gates as dq
from taxi.orchestration import batch


def test_monthly_sources_and_checks(spark, tmp_path, monkeypatch):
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
    checks = [
        dq.check("2023-08", "flag.duplicate", 2 / 3, 0.005, "warn"),
        dq.check("2023-08", "psi.fare_amount", 0.25, 0.2, "warn"),
        dq.check("2023-09", "flag.duplicate", 0.5, 0.005, "warn"),
        dq.check("crawl", "c5.missing", 0, 0),
    ]
    monkeypatch.setattr(dq, "s3a", lambda *parts: str(tmp_path.joinpath(*parts)))
    dq.write_report(spark, checks, "dag:01", "2023-10-01")
    report = spark.read.parquet(dq.report_path("dag:01"))
    result = b3.dq_monthly(silver, quarantine, report)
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
    assert a.month_flag_rate == b.month_flag_rate == 2 / 3
    assert a.flag_limit == 0.005 and a.month_flag_status == "warn"
    assert a.month_warnings == 2 and a.month_errors == 0
    assert by_key["2023-09-01", "curb", "duplicate"].month_warnings == 1
    assert by_key["2023-09-01", "unknown", "unknown_zone"].rows == 1
    assert by_key["2023-08-01", "cmt", "quarantine:invalid_cast"].share == 1
    assert by_key["2023-08-01", "curb", "quarantine:missing_required"].flag_limit is None


def test_airflow_reads_only_current_report(monkeypatch):
    spark = Mock()
    run = Mock()
    monkeypatch.setattr(batch.b3, "run", run)
    batch.gold(spark, "run/01", "2023-09-01")
    spark.read.parquet.assert_called_once_with(dq.report_path("run/01"))
    assert run.call_args.kwargs["checks"] is spark.read.parquet.return_value
    assert dq.report_path("run/01") != dq.report_path("run/02")
