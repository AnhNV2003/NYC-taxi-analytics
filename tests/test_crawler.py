import base64
import json
from datetime import datetime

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


class Resp:
    def __init__(self, body, status=200):
        self.status_code = status
        self._body = body
        self.text = json.dumps(body)
        self.url = "http://sim/curb/v3/trips"
        self.headers = {}

    def json(self):
        return self._body

    def raise_for_status(self):
        pass


def curb(monkeypatch, state, now):
    from unittest.mock import Mock

    from crawler import sources
    from crawler.base import Checkpoint

    monkeypatch.setattr(Checkpoint, "load", lambda self: state)
    monkeypatch.setattr(Checkpoint, "save", lambda self, s: None)
    monkeypatch.setattr(sources, "virtual_now", lambda http: now)
    crawler = sources.CurbCrawler(Mock())
    crawler.gap = Mock()
    return crawler


def test_backlog_moves_to_catchup_job(monkeypatch):
    import pandas as pd

    from simulator.store import encode_cursor

    now = datetime(2023, 9, 5, 12)
    cursor = encode_cursor(pd.Timestamp("2023-09-05 08:00"), "k")
    crawler = curb(monkeypatch, {"cursor": cursor}, now)
    crawler.split_backlog(now)
    assert crawler.state["cursor"] is None
    assert crawler.state["from"] == now.isoformat()
    assert crawler.state["catchup"] == [
        {"start": "2023-09-05T08:00:00", "end": now.isoformat(), "cursor": cursor}
    ]
    # cursor gần giờ ảo thì không tách
    fresh = curb(monkeypatch, {"cursor": encode_cursor(pd.Timestamp(now), "k")}, now)
    fresh.split_backlog(now)
    assert "catchup" not in fresh.state


def test_catchup_reports_expired_part_and_pages_rest(monkeypatch):
    import pandas as pd

    from simulator.store import encode_cursor

    now = datetime(2023, 9, 8, 12)
    job = {"start": "2023-09-04T00:00:00", "end": "2023-09-08T11:00:00", "cursor": None}
    crawler = curb(monkeypatch, {"catchup": [job]}, now)
    c1 = encode_cursor(pd.Timestamp("2023-09-06 01:00"), "a")
    c2 = encode_cursor(pd.Timestamp("2023-09-06 02:00"), "b")
    pages = iter(
        [
            Resp({"data": [{"id": 1}], "next_cursor": c1, "has_more": True}),
            Resp({"data": [{"id": 2}], "next_cursor": c2, "has_more": False}),
        ]
    )
    calls = []

    def get(url, params=None, headers=None):
        calls.append(dict(params))
        return next(pages)

    crawler.http.get = get
    crawler.catch_up()
    lower = now - crawler.retention + crawler.retention_margin
    crawler.gap.assert_called_once_with(datetime(2023, 9, 4), lower, "catch-up outside retention")
    assert calls[0]["from"] == lower.isoformat() and "cursor" not in calls[0]
    assert calls[1]["cursor"] == c1
    assert crawler.state["catchup"] == []
    assert crawler.sink.send.call_count == 2


def test_durable_index_raises_after_retries(monkeypatch):
    import pytest

    from crawler import base

    monkeypatch.setattr(base.time, "sleep", lambda s: None)
    calls = []

    class Bad:
        status_code = 400
        text = "mapper_parsing_exception"

    def post(url, json, timeout):
        calls.append(url)
        return Bad()

    monkeypatch.setattr(base.requests, "post", post)
    sink = base.Sink.__new__(base.Sink)
    sink.es_url = "http://es:9200"
    sink.index("crawler-metrics", {})  # best-effort: không ném lỗi
    with pytest.raises(RuntimeError):
        sink.index("crawler-gaps", {}, doc_id="curb-1-x", durable=True)
    assert calls[-1] == "http://es:9200/crawler-gaps/_doc/curb-1-x"
    assert len(calls) == 1 + 5
