from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

from taxi.orchestration import runtime


def test_record_task_uses_runtime_timestamps(monkeypatch):
    es = Mock()
    monkeypatch.setattr(runtime.esu, "client", lambda: es)
    start = datetime(2023, 9, 1, tzinfo=UTC)
    ti = SimpleNamespace(
        task_id="o6_evaluate_model",
        state="success",
        start_date=start,
        end_date=start + timedelta(seconds=12),
    )
    runtime.record_task({"ti": ti, "run_id": "test"})
    doc = es.update.call_args.kwargs["doc"]
    assert doc["status"] == "success"
    assert doc["step_durations_s"] == {"o6_evaluate_model": 12.0}


def test_prune_keeps_serving_and_previous(monkeypatch):
    from taxi.jobs import b4_publish
    from taxi.orchestration import maintenance

    dates = {"v-r1": 1, "v-r2": 2, "v-r3": 3, "v-r4": 4}
    deleted = []

    class Indices:
        def get_alias(self, index):
            return {index: {"aliases": {}}}

        def delete(self, index):
            deleted.append(index)

    class Es:
        indices = Indices()

        def exists(self, **_):
            return False

    spec = type("S", (), {"alias": "v"})
    monkeypatch.setattr(maintenance.esu, "client", lambda: Es())
    monkeypatch.setattr(b4_publish, "VIEWS", {"v": spec})
    monkeypatch.setattr(b4_publish, "alias_targets", lambda es, alias: ["v-r3"])
    monkeypatch.setattr(b4_publish, "creation_dates", lambda es, pattern: dates)
    maintenance.prune()
    assert deleted == ["v-r1"]
    deleted.clear()
    maintenance.prune(building=False)
    assert deleted == ["v-r1", "v-r4"]
