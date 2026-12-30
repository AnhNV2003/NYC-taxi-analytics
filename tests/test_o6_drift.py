from datetime import datetime, timedelta

import pytest

from taxi.jobs import ml_forecast as mf

META = {"version": "v1", "spec": "lightgbm", "metrics": {"wape_h1": 0.14}}
TARGET = datetime(2023, 9, 10, 12)


class FakeES:
    """Đủ `count` theo khoảng giờ và `update` kiểu upsert (gộp trường) như Elasticsearch."""

    def __init__(self) -> None:
        self.docs = {}

    def count(self, index, query, ignore_unavailable):
        window = query["bool"]["filter"][2]["range"]["window_start"]
        asked = [d["window_start"] for d in self.docs.values() if d.get("retrain_requested")]
        return {"count": sum(window["gt"] < at < window["lt"] for at in asked)}

    def update(self, index, id, doc, doc_as_upsert, retry_on_conflict):
        self.docs[id] = {**self.docs.get(id, {}), **doc}


def scores(hours: int, wape: float) -> list[dict]:
    return [{"_source": {"mae": wape, "zones": 100, "actual_total": 100.0}} for _ in range(hours)]


def run(monkeypatch, hits, es, target=TARGET, can_retrain=True):
    monkeypatch.setattr(mf.helpers, "scan", lambda *a, **k: iter(hits))
    return mf.drift(es, target, META, "now", can_retrain)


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
    again = run(monkeypatch, scores(24, 0.5), es, TARGET + timedelta(hours=1))
    assert again["breach"] and not again["retrain"]


@pytest.mark.parametrize("order", [("dag",), ("service", "dag"), ("dag", "service")])
def test_service_does_not_block_or_repeat_dag_retrain(monkeypatch, order):
    # service `forecast` và DAG `ml_forecast` cùng chạy: vẫn đúng một lần xin / 24 giờ ảo
    es, asked = FakeES(), {"dag": 0, "service": 0}
    for hour in range(24):
        for who in order:
            target = TARGET + timedelta(hours=hour)
            asked[who] += run(monkeypatch, scores(24, 0.5), es, target, who == "dag")["retrain"]
    assert asked == {"dag": 1, "service": 0}
    assert len(es.docs) == 24


def test_rerun_of_same_hour_repeats_the_request(monkeypatch):
    es = FakeES()
    assert run(monkeypatch, scores(24, 0.5), es)["retrain"]
    assert run(monkeypatch, scores(24, 0.5), es)["retrain"]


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
