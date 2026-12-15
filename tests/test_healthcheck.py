import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from healthcheck import CheckError, Status, check_lag, parse_ts, run  # noqa: E402

END = parse_ts("2023-09-08T00:00:00")


def test_parse_ts_naive_is_new_york():
    assert parse_ts("2023-09-01T04:00:00Z") == parse_ts("2023-09-01T00:00:00")


def test_lag_within_limit_and_after_sim_end():
    now = parse_ts("2023-09-01T05:30:00")
    assert "trễ 1.5" in check_lag("x", parse_ts("2023-09-01T04:00:00"), now, END, 2)
    # simulator đã chạy hết: so với SIM_END, không với giờ ảo hiện tại
    late = parse_ts("2023-09-11T00:00:00")
    assert "trễ 1.0" in check_lag("x", parse_ts("2023-09-07T23:00:00"), late, END, 2)


def test_lag_too_old_or_missing_fails():
    now = parse_ts("2023-09-01T05:30:00")
    with pytest.raises(CheckError):
        check_lag("x", parse_ts("2023-09-01T01:00:00"), now, END, 2)
    with pytest.raises(CheckError):
        check_lag("x", None, now, END, 2)


def test_run_reports_each_component():
    def boom(ctx):
        raise CheckError("down")

    results = run(None, [("a", lambda ctx: Status("warn", "yellow")), ("b", boom)])
    assert results == [("a", "warn", "yellow"), ("b", "error", "CheckError: down")]
