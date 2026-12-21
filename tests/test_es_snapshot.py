from unittest.mock import MagicMock

import pytest

from taxi.jobs import es_snapshot as snap


def test_latest_picks_newest_success():
    items = [
        {"snapshot": "a", "state": "SUCCESS", "start_time_in_millis": 1},
        {"snapshot": "b", "state": "SUCCESS", "start_time_in_millis": 3},
        {"snapshot": "c", "state": "FAILED", "start_time_in_millis": 5},
    ]
    assert snap.latest(items) == "b"


def test_latest_without_success_exits():
    with pytest.raises(SystemExit):
        snap.latest([{"snapshot": "c", "state": "PARTIAL", "start_time_in_millis": 5}])


def test_restore_test_skips_aliases_and_cleans_up():
    es = MagicMock()
    es.cat.indices.side_effect = [
        [{"index": "restored-eda-1", "docs.count": "10"}],
        [{"index": "eda-1", "docs.count": "10"}],
    ]
    snap.restore_test(es, "nightly-x", ["eda-*"])
    kwargs = es.snapshot.restore.call_args.kwargs
    assert kwargs["include_aliases"] is False
    assert kwargs["include_global_state"] is False
    assert kwargs["rename_replacement"] == "restored-$1"
    es.indices.delete.assert_called_once_with(index="restored-eda-1")


def test_setup_readonly_skips_policy():
    es = MagicMock()
    snap.setup(es, readonly=True)
    settings = es.snapshot.create_repository.call_args.kwargs["repository"]["settings"]
    assert settings["readonly"] is True
    assert settings["base_path"] == snap.BASE_PATH
    es.slm.put_lifecycle.assert_not_called()


def test_wait_tolerates_snapshot_not_registered_yet(monkeypatch):
    from elasticsearch import NotFoundError

    monkeypatch.setattr(snap.time, "sleep", lambda _: None)
    es = MagicMock()
    es.snapshot.get.side_effect = [
        NotFoundError("missing", MagicMock(), None),
        {"snapshots": [{"state": "IN_PROGRESS"}]},
        {"snapshots": [{"state": "SUCCESS", "snapshot": "s"}]},
    ]
    assert snap.wait(es, "s")["state"] == "SUCCESS"
