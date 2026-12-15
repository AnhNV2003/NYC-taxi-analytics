from datetime import datetime, timedelta

import pytest

from taxi.jobs import ml_forecast as mf

META = {"version": "v1", "spec": "lightgbm", "metrics": {"wape_h1": 0.14}}
TARGET = datetime(2023, 9, 10, 12)


class FakeES:
    def __init__(self, asked: int = 0) -> None:
        self.asked = asked
        self.docs = {}

    def count(self, index, query, ignore_unavailable):
        return {"count": self.asked}

    def index(self, index, id, document):
        self.docs[id] = document


def scores(hours: int, wape: float) -> list[dict]:
    return [{"_source": {"mae": wape, "zones": 100, "actual_total": 100.0}} for _ in range(hours)]


def run(monkeypatch, hits, es):
    monkeypatch.setattr(mf.helpers, "scan", lambda *a, **k: iter(hits))
    return mf.drift(es, TARGET, META, "now")


def test_rolling_wape_weights_hours_by_volume():
    rows = [
        {"mae": 1.0, "zones": 10, "actual_total": 100.0},
        {"mae": 0.1, "zones": 10, "actual_total": 900.0},
    ]
    assert mf.rolling_wape(rows) == (0.011, 2)


def test_threshold_follows_model_holdout_wape():
    assert mf.drift_limit(META) == pytest.approx(0.21)
    assert mf.drift_limit({}) == mf.DRIFT_DEFAULT


def test_too_few_scored_hours_gives_no_verdict(monkeypatch):
    assert run(monkeypatch, scores(mf.DRIFT_MIN_HOURS - 1, 0.9), FakeES()) is None


def test_breach_writes_alert_and_requests_retrain_once(monkeypatch):
    es = FakeES()
    out = run(monkeypatch, scores(24, 0.5), es)
    assert out["breach"] and out["retrain"]
    doc = es.docs[f"{TARGET:%Y%m%d%H}-v1"]
    assert doc["retrain_requested"] and doc["model_version"] == "v1"
    # đã xin retrain trong 24 giờ qua: chỉ cảnh báo
    again = run(monkeypatch, scores(24, 0.5), FakeES(asked=1))
    assert again["breach"] and not again["retrain"]


def test_healthy_model_raises_nothing(monkeypatch):
    es = FakeES()
    out = run(monkeypatch, scores(24, 0.1), es)
    assert out == {"wape_24h": 0.1, "limit": 0.21, "hours": 24, "breach": False, "retrain": False}
    assert not es.docs


def test_window_covers_previous_24_hours(monkeypatch):
    seen = {}

    def scan(es, index, query, ignore_unavailable):
        seen.update(query["query"]["bool"]["filter"][2]["range"]["window_start"])
        return iter([])

    monkeypatch.setattr(mf.helpers, "scan", scan)
    mf.drift(FakeES(), TARGET, META, "now")
    assert seen["lte"] == mf.esu.iso_ny(TARGET)
    assert seen["gte"] == mf.esu.iso_ny(TARGET - timedelta(hours=23))
