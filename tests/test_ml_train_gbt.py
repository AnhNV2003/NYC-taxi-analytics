from datetime import datetime

import pytest

from taxi.jobs.ml_train_gbt import dst_unsafe_origins, horizon_frame, prepare, scores

META = {"start": "2023-01-01T00:00:00", "end": "2023-12-01T00:00:00"}


def test_excludes_nonexistent_and_repeated_wall_hours():
    invalid = dst_unsafe_origins(*(datetime.fromisoformat(date) for date in META.values()))
    assert datetime(2023, 3, 12, 0) in invalid
    assert datetime(2023, 3, 12, 2) in invalid
    assert datetime(2023, 3, 19, 0) in invalid
    assert datetime(2023, 11, 5, 1) in invalid
    assert datetime(2023, 11, 5, 2) not in invalid


def test_pilot_scope_and_target_calendar(spark):
    raw = spark.sql("""
        SELECT * FROM VALUES
          (TIMESTAMP_NTZ'2023-03-12 00:00:00', 'train', 1D, 10D, 12D),
          (TIMESTAMP_NTZ'2023-07-31 23:00:00', 'validation', 1D, 10D, 12D),
          (TIMESTAMP_NTZ'2023-08-01 00:00:00', 'test', 1D, 10D, 12D)
        AS rows(hour, split, zone_index, same_hour_4w_h1, y_h1)
    """)
    filtered = prepare(raw, META, None)
    frame, features = horizon_frame(filtered, 1)
    valid = frame.filter("split = 'validation'")
    actual = valid.first()
    assert frame.count() == 1
    assert (actual.target_hour, actual.target_dow, actual.target_month) == (0, 1, 8)
    assert "actual" not in features and "split" not in features
    assert scores(valid, "baseline") == {"rows": 1, "mae": 2.0, "wape": pytest.approx(2 / 12)}
