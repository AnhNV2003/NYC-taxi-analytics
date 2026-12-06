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
