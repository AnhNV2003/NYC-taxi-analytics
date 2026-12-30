"""Model A2 LightGBM: luật công bố, feature không nhìn trước, train = serving, model và fallback."""

import pickle
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

from taxi.jobs.ml_train import windows
from taxi.ml import models
from taxi.ml.data import trips_from_es, trips_from_silver
from taxi.ml.features import (
    A2_HISTORY_HOURS,
    CMT_FILE_MINUTES,
    HORIZONS,
    SOURCE_DELAY_S,
    VENDOR_SOURCE,
    Context,
    a2_columns,
    build_features,
    complete_grid,
    trip_visibility,
)

ZONES = [1, 2, 3]
START = datetime(2023, 5, 1)
HOURS = 65 * 24  # 01/05 -> 05/07/2023, đủ lịch sử cho mốc 01/07
assert HOURS > A2_HISTORY_HOURS + 48


def silver_rows() -> pd.DataFrame:
    """Chuyến giả theo cột silver (UTC), đủ các nguồn và mốc biên."""
    t = pd.Timestamp("2023-07-01 14:00", tz="UTC")  # 10:00 New York
    rows = [
        (t + pd.Timedelta(minutes=5), t + pd.Timedelta(minutes=20), 1, 2),  # curb: +300s
        (t + pd.Timedelta(minutes=50), t + pd.Timedelta(minutes=56), 1, 2),  # curb: 13:01 > h+1
        (t + pd.Timedelta(minutes=20), t + pd.Timedelta(minutes=44), 2, 1),  # cmt: file 15'
        (t + pd.Timedelta(minutes=40), t + pd.Timedelta(minutes=46), 2, 1),  # cmt: công bố h+1
        (t + pd.Timedelta(minutes=55), t + pd.Timedelta(minutes=59, seconds=40), 3, 6),  # mh
        (t + pd.Timedelta(minutes=30), t + pd.Timedelta(hours=1, minutes=58), 3, 7),  # chuyến dài
    ]
    return pd.DataFrame(
        rows, columns=["pickup_datetime", "dropoff_datetime", "pu_location_id", "vendor_id"]
    )


def es_docs(rows: pd.DataFrame) -> list[dict]:
    """Cùng chuyến dưới dạng document `realtime-trips` (giờ New York kèm offset)."""
    return [
        {
            "pickup_datetime": r.pickup_datetime.tz_convert("America/New_York").isoformat(),
            "dropoff_datetime": r.dropoff_datetime.tz_convert("America/New_York").isoformat(),
            "pu_location_id": r.pu_location_id,
            "source": VENDOR_SOURCE.get(r.vendor_id, "curb"),
        }
        for r in rows.itertuples()
    ]


def test_publication_rule_matches_simulator_config():
    cfg = yaml.safe_load((Path(__file__).parents[1] / "conf" / "simulator.yaml").read_text())
    assert cfg["cmt_file_minutes"] == CMT_FILE_MINUTES
    for source, (_, hi) in cfg["delay_seconds"].items():
        assert SOURCE_DELAY_S[source] == hi
    for source in ("cmt", "mh"):
        assert all(VENDOR_SOURCE[v] == source for v in cfg["sources"][source])
    assert cfg["sources"]["default"] == "curb"


def test_trip_visibility_counts_only_published_trips():
    vis = trip_visibility(trips_from_silver(silver_rows())).set_index("zone_id")
    hour = pd.Timestamp("2023-07-01 10:00")
    assert (vis["hour"] == hour).all()
    # zone 1: chuyến 10:50 trả 10:56 + 300s = 11:01 > 11:00 -> chỉ thấy ở tuổi 2
    assert vis.loc[1, ["vis1_q0", "vis1_q3", "vis2"]].tolist() == [1, 0, 2]
    # zone 2 (cmt): trả 10:44 -> file 10:45, trả 10:46 -> file 11:00 (vẫn kịp mốc 11:00)
    assert vis.loc[2, ["vis1_q1", "vis1_q2", "vis2"]].tolist() == [1, 1, 2]
    # zone 3: mh trả 10:59:40 + 30s > 11:00; chuyến dài trả 11:58 -> chỉ thấy ở tuổi 2
    assert vis.loc[3, [f"vis1_q{q}" for q in range(4)]].sum() == 0
    assert vis.loc[3, "vis2"] == 2


def test_training_and_serving_trips_give_same_visibility():
    rows = silver_rows()
    train = trip_visibility(trips_from_silver(rows))
    serve = trip_visibility(trips_from_es(es_docs(rows)))
    pd.testing.assert_frame_equal(train, serve, check_dtype=False)


def context(visibility: pd.DataFrame | None = None) -> Context:
    hours = pd.date_range(START, periods=HOURS + 24, freq="h")
    rng = np.random.default_rng(1)
    weather = pd.DataFrame({"time": hours})
    for col in ("temperature_2m", "precipitation", "rain", "snowfall", "wind_speed_10m"):
        weather[col] = rng.random(len(hours))
    weather["weather_code"] = 3
    zones = pd.DataFrame(
        {
            "LocationID": ZONES,
            "borough": ["Manhattan", "Manhattan", "Queens"],
            "lat": [40.70, 40.72, 40.75],
            "lon": [-74.00, -73.99, -73.90],
        }
    )
    if visibility is None:
        visibility = trip_visibility(trips_from_silver(silver_rows()))
    return Context(
        visibility=visibility,
        weather=weather,
        holidays={date(2023, 7, 4): "Independence Day"},
        zones=zones,
    )


def grid() -> pd.DataFrame:
    rng = np.random.default_rng(0)
    series = pd.DataFrame(
        [
            {"zone_id": z, "hour": START + timedelta(hours=h), "pickups": float(rng.poisson(5 * z))}
            for z in ZONES
            for h in range(HOURS)
        ]
    )
    return complete_grid(series, START, START + timedelta(hours=HOURS), zones=ZONES)


def a2_frame(g: pd.DataFrame, ctx: Context, at: pd.Timestamp) -> np.ndarray:
    feats = build_features(g, ctx)
    cols = list(dict.fromkeys(c for k in HORIZONS for c in a2_columns(k)))
    return feats.loc[feats["hour"] == at, cols].to_numpy(dtype="float64")


def test_a2_features_use_only_published_data():
    g, ctx = grid(), context()
    issue = pd.Timestamp("2023-07-01 11:00")
    last = issue - pd.Timedelta(hours=1)
    before = a2_frame(g, ctx, last)
    assert len(before) == len(ZONES) and not np.isnan(before).any()
    # số đủ của 2 giờ đón gần nhất và mọi thứ từ mốc phát trở đi chưa biết tại mốc phát
    g2 = g.copy()
    g2.loc[g2["hour"] >= issue - pd.Timedelta(hours=2), "pickups"] = 999.0
    vis = ctx.visibility.copy()
    later = vis.assign(hour=issue, vis1_q0=500, vis2=500)
    # vis2 của giờ đón t là số công bố tới t + 2h, chưa biết tại mốc phát t + 1h
    vis = vis.assign(vis2=777)
    ctx2 = context(pd.concat([vis, later], ignore_index=True))
    np.testing.assert_array_equal(before, a2_frame(g2, ctx2, last))
    # chuyến đã công bố trước mốc phát thì phải được dùng
    assert not np.array_equal(before, a2_frame(g, context(vis.iloc[:0]), last))


def test_a2_calendar_follows_target_hour():
    feats = build_features(grid(), context())
    row = feats[feats["hour"] == pd.Timestamp("2023-07-03 22:00")].iloc[0]
    assert row["hour_h1"] == 23 and row["hour_h2"] == 0 and row["hour_h3"] == 1
    assert row["holiday_h1"] == 14  # 03/07 là ngày cận lễ
    assert row["holiday_h2"] == 3  # 04/07 là Independence Day
    assert row["holiday_prev_h2"] == 14  # 03/07 là ngày cận lễ


def synthetic_frame(n_hours: int, seed: int) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    rows = n_hours * 4
    names = list(dict.fromkeys(c for k in HORIZONS for c in a2_columns(k)))
    df = pd.DataFrame(rng.random((rows, len(names))).astype("float32"), columns=names)
    df["zone_id"] = np.tile([1, 2, 3, 4], n_hours)
    for c in names:
        if c.startswith(("hour_", "dow_", "month_", "holiday")):
            df[c] = rng.integers(0, 5, rows)
    level = np.where(df["zone_id"] == 4, 60.0, 3.0)
    for k in HORIZONS:
        df[f"median8_h{k}"] = level
        df[f"y_h{k}"] = level * (1 + df[f"mean4_h{k}"]) + rng.normal(0, 1, rows)
    return df


def test_lightgbm_model_fits_predicts_and_pickles():
    pytest.importorskip("lightgbm")
    model = models.resolve("lightgbm")
    model.fit(synthetic_frame(400, 0), valid=synthetic_frame(100, 1))
    assert model.busy_zones == [4]
    test = synthetic_frame(50, 2)
    pred = model.predict(test)
    assert pred.shape == (len(test), len(HORIZONS)) and (pred >= 0).all()
    clone = pickle.loads(pickle.dumps(model))
    np.testing.assert_allclose(clone.predict(test), pred)
    assert models.evaluate(model, test)["wape_h1"] < 0.2
    with pytest.raises(ValueError):
        models.resolve("lightgbm").fit(test)


def test_forecast_falls_back_to_baseline_when_model_fails():
    from taxi.jobs.ml_forecast import predict

    class Broken:
        def predict(self, df):
            raise KeyError("zone_vis_1h")

    row = pd.DataFrame({f"same_hour_4w_h{k}": [float(k)] for k in HORIZONS})
    pred, meta = predict(Broken(), {"name": "lightgbm", "version": "v1"}, row)
    assert meta == models.FALLBACK
    assert pred.tolist() == [[1.0, 2.0, 3.0]]


def test_training_windows_match_experiment_split():
    split = windows(datetime(2023, 9, 1))
    assert split["train"] == (datetime(2021, 12, 1), datetime(2022, 12, 1))
    assert split["selection"] == (datetime(2022, 12, 1), datetime(2023, 6, 1))
    assert split["holdout"] == (datetime(2023, 6, 1), datetime(2023, 9, 1))


def wapes(*values):
    return {f"wape_h{k}": v for k, v in zip(HORIZONS, values, strict=True)}


@pytest.mark.parametrize(
    ("new", "serving", "expected"),
    [
        (wapes(0.13, 0.14, 0.14), wapes(0.14, 0.14, 0.15), True),
        (wapes(0.16, 0.16, 0.16), wapes(0.14, 0.14, 0.15), False),  # hơn baseline, kém model cũ
        (wapes(0.14, 0.14, 0.15), wapes(0.14, 0.14, 0.15), False),  # ngang nhau thì giữ model cũ
        (wapes(0.13, 0.13, 0.19), wapes(0.20, 0.20, 0.20), False),  # h+3 kém baseline
        (wapes(0.16, 0.16, 0.16), None, True),  # chưa có model đang phục vụ
    ],
)
def test_promotion_requires_beating_baseline_and_serving_model(new, serving, expected):
    from taxi.jobs.ml_train import better

    assert better(new, wapes(0.18, 0.18, 0.18), serving) is expected


class Scaled:
    """Model giả: dự báo = hệ số x nhu cầu thật (WAPE = |1 - hệ số|), cần cột riêng `extra`."""

    name = "scaled"
    columns = ["extra"]

    def __init__(self, factor=1.0):
        self.factor = factor

    def fit(self, df, valid=None):
        return self

    def predict(self, df):
        assert "extra" in df
        return self.factor * df[[f"y_h{k}" for k in HORIZONS]].to_numpy()


@pytest.mark.parametrize(("factor", "promoted"), [(0.95, True), (0.85, False)])
def test_train_run_scores_serving_model_on_same_holdout(monkeypatch, factor, promoted):
    from taxi.jobs import ml_train

    hours = pd.date_range("2021-12-01", "2023-09-01", freq="D", inclusive="left")
    frame = pd.DataFrame({"zone_id": 1, "hour": hours, "extra": 0.0})
    for k in HORIZONS:
        frame[f"y_h{k}"], frame[f"same_hour_4w_h{k}"] = 10.0, 8.0  # baseline WAPE = 20%
    seen, done = {}, {}

    def build_cache(start, end, columns, folder):
        seen["columns"] = columns
        frame[columns].to_parquet(folder / "all.parquet", index=False)

    monkeypatch.setattr(ml_train, "build_cache", build_cache)
    monkeypatch.setattr(ml_train, "dataset_version", dict)
    monkeypatch.setattr(
        ml_train, "read_gold_manifest", lambda: {"batch_cutoff": "2023-09-01T00:00:00"}
    )
    monkeypatch.setattr(models, "resolve", lambda spec: Scaled(factor))
    monkeypatch.setattr(models, "current", lambda: (Scaled(0.9), {"version": "old"}))
    monkeypatch.setattr(models, "save", lambda model, meta: done.update(meta=meta) or "new")
    monkeypatch.setattr(models, "promote", lambda *a: done.update(promoted=a))

    out = ml_train.run("scaled", datetime(2023, 9, 1))
    assert "extra" in seen["columns"]
    assert out["serving_version"] == "old" and out["serving_metrics"]["wape_h1"] == 0.1
    assert out["promoted"] is promoted and done["meta"]["promoted"] is promoted
    assert ("promoted" in done) is promoted


def test_unusable_serving_model_does_not_block_promotion():
    from taxi.jobs.ml_train import evaluate_serving

    class Broken:
        def predict(self, df):
            raise KeyError("zone_vis_1h")

    frame = pd.DataFrame({f"y_h{k}": [1.0] for k in HORIZONS})
    assert evaluate_serving(Broken(), {"version": "v1"}, frame) is None
    assert evaluate_serving(models.SameHourBaseline(), models.FALLBACK, frame) is None
