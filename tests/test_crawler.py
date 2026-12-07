import base64

from crawler.base import TOPICS, envelope


class FakeResp:
    status_code = 200
    headers = {"Content-Type": "application/gzip", "Set-Cookie": "secret", "X-Revision": "2"}


def test_envelope_keeps_raw_payload_and_safe_headers():
    env = envelope(
        "cmt", "cmt-1", FakeResp(), "http://sim/f", b"\x1f\x8b", "application/gzip", {"revision": 2}
    )
    assert env["payload_encoding"] == "base64"
    assert base64.b64decode(env["payload"]) == b"\x1f\x8b"
    assert env["request"]["headers"] == {"content-type": "application/gzip", "x-revision": "2"}
    assert env["revision"] == 2 and env["source"] == "cmt"
    text = envelope("curb", "curb-1", None, "u", '{"data": []}', "application/json")
    assert text["payload_encoding"] == "utf-8" and text["request"]["status"] is None


def test_topics_cover_all_sources():
    assert set(TOPICS) == {"curb", "cmt", "mh", "portal"}


def test_failed_delivery_rewinds_nested_checkpoint(monkeypatch):
    from unittest.mock import Mock

    import pytest

    from crawler.base import Checkpoint, Crawler

    monkeypatch.setattr(Checkpoint, "load", lambda self: {"files": {"a": 1}})
    monkeypatch.setattr(Checkpoint, "save", lambda self, state: None)
    crawler_class = type("FileCrawler", (Crawler,), {"source": "cmt"})
    sink = Mock()
    crawler = crawler_class(sink)
    crawler.state["files"]["a"] = 2
    crawler.commit()
    crawler.state["files"]["a"] = 3
    sink.flush.side_effect = RuntimeError("delivery failed")
    with pytest.raises(RuntimeError):
        crawler.commit()
    assert crawler.state == {"files": {"a": 2}}


def test_expired_push_notice_reports_only_unavailable_interval(monkeypatch):
    from datetime import datetime
    from unittest.mock import Mock

    from crawler.base import Checkpoint
    from crawler.sources import PushCrawler

    monkeypatch.setattr(Checkpoint, "load", lambda self: {})
    crawler = PushCrawler(Mock())
    sink = Mock()
    monkeypatch.setattr(crawler, "gap", sink)
    crawler.report_expired_replay(
        '{"reason":"replay window exceeded","gap_start":"2023-09-01T00:00:00",'
        '"gap_end":"2023-09-01T01:00:00"}'
    )
    sink.assert_called_once_with(
        datetime(2023, 9, 1), datetime(2023, 9, 1, 1), "push replay window exceeded"
    )
