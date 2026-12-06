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
