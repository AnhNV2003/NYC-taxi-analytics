from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import pytest

from taxi.ml import models
from taxi.ml.features import FEATURES, WEEK, build_features, complete_grid, feature_matrix


def series(hours: int = 5 * WEEK) -> pd.DataFrame:
    start = datetime(2023, 7, 1)
    rows = [
        {"zone_id": z, "hour": start + timedelta(hours=h), "pickups": (h % 24) * z}
        for z in (1, 2)
        for h in range(hours)
        if h % 7  # bỏ bớt giờ để kiểm tra lưới tự điền 0
    ]
    return pd.DataFrame(rows), start


def test_complete_grid_fills_zero():
    df, start = series(48)
    grid = complete_grid(df, start, start + timedelta(hours=48), zones=[1, 2, 3])
    assert len(grid) == 3 * 48
    assert grid.loc[grid["zone_id"] == 3, "pickups"].sum() == 0


def test_features_do_not_look_ahead():
    df, start = series()
    grid = complete_grid(df, start, start + timedelta(hours=5 * WEEK), zones=[1, 2])
    feats = build_features(grid)
    a = feats[feats["hour"] == start + timedelta(hours=4 * WEEK + 10)]
    # đổi dữ liệu sau thời điểm t không được làm đổi feature tại t
    grid2 = grid.copy()
    grid2.loc[grid2["hour"] > start + timedelta(hours=4 * WEEK + 10), "pickups"] = 999
    b = build_features(grid2)
    b = b[b["hour"] == start + timedelta(hours=4 * WEEK + 10)]
    assert np.array_equal(feature_matrix(a), feature_matrix(b))
    assert feature_matrix(a).shape == (2, len(FEATURES))


def test_baseline_is_same_hour_average():
    df, start = series()
    grid = complete_grid(df, start, start + timedelta(hours=5 * WEEK), zones=[1, 2])
    feats = build_features(grid).dropna(subset=["y_h1"])
    row = feats[feats["hour"] == start + timedelta(hours=4 * WEEK + 30)]
    pred = models.SameHourBaseline().predict(row)
    target = start + timedelta(hours=4 * WEEK + 31)
    for i, zone in enumerate(row["zone_id"]):
        past = [
            grid.loc[(grid.zone_id == zone) & (grid.hour == target - timedelta(weeks=w)), "pickups"]
            for w in range(1, 5)
        ]
        assert pred[i, 0] == pytest.approx(np.mean([p.iloc[0] for p in past]))
    metrics = models.evaluate(models.SameHourBaseline(), feats[feats["hour"] >= target])
    assert metrics["rows"] > 0 and metrics["wape_h1"] >= 0


def test_resolve_plugin():
    assert isinstance(models.resolve("baseline"), models.SameHourBaseline)
    assert isinstance(models.resolve("taxi.ml.models:SameHourBaseline"), models.SameHourBaseline)
    with pytest.raises(ValueError):
        models.resolve("khong_hop_le")


def test_dispatch_prioritizes_shortage():
    from taxi.jobs.ml_forecast import dispatch

    common = {"horizon": 1, "baseline": 10, "forecast_made_at": "2023-09-01T09:00"}
    docs = [dict(common, zone_id=1, predicted=25), dict(common, zone_id=2, predicted=20)]
    ranked = dispatch(docs, {1: 24, 2: 2})
    assert [(r["zone_id"], r["expected_gap"]) for r in ranked] == [(2, 18), (1, 1)]


def test_dc7_excludes_targets_crossing_split_boundaries():
    from taxi.jobs.dc7_demand import split_features

    frame = pd.DataFrame({"hour": pd.date_range("2023-01-01", periods=24, freq="h")})
    for target in ("y_h1", "y_h2", "y_h3"):
        frame[target] = 1
    start = frame["hour"].iloc[0]
    result = split_features(
        frame, start + timedelta(hours=8), start + timedelta(hours=16), start + timedelta(hours=24)
    )
    assert result.groupby("split").size().to_dict() == {"test": 5, "train": 5, "validation": 5}
