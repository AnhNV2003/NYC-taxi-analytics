from __future__ import annotations

import argparse
import threading
from datetime import date
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests

import install_dataset as inst

PUBLISHED = {
    f"yellow_tripdata_{ym}.parquet": f"parquet-bytes-{ym}".encode()
    for ym in ["2016-01", "2016-02", "2016-03", "2026-08", "2026-09"]
}
TRUNCATED = "yellow_tripdata_2016-02.parquet"


class FakeTLC(BaseHTTPRequestHandler):
    truncate = True

    def _lookup(self):
        return PUBLISHED.get(self.path.rsplit("/", 1)[-1])

    def do_HEAD(self):
        body = self._lookup()
        self.send_response(200 if body else 403)  # CloudFront answers 403 for missing keys
        self.send_header("Content-Length", str(len(body or b"")))
        self.end_headers()

    def do_GET(self):
        body = self._lookup()
        if body is None:
            self.send_response(403)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if FakeTLC.truncate and self.path.endswith(TRUNCATED):
            self.wfile.write(body[:5])  # connection drops mid-file
            return
        self.wfile.write(body)

    def log_message(self, *args):
        pass


@pytest.fixture
def server():
    FakeTLC.truncate = True
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), FakeTLC)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{httpd.server_port}/trip-data"
    httpd.shutdown()


def test_month_range_crosses_years():
    months = inst.month_range((2016, 11), (2017, 2))
    assert months == [(2016, 11), (2016, 12), (2017, 1), (2017, 2)]
    assert len(inst.month_range((2016, 1), (2026, 9))) == 129
    assert inst.month_range((2017, 1), (2016, 12)) == []


@pytest.mark.parametrize("value", ["2016", "2016-13", "16-01", "abc"])
def test_parse_year_month_rejects_bad_input(value):
    with pytest.raises(argparse.ArgumentTypeError):
        inst.parse_year_month(value)


def test_detect_latest_month_probes_backwards(server):
    with requests.Session() as session:
        assert inst.detect_latest_month(session, server, today=date(2026, 12, 4)) == (2026, 9)


def test_detect_latest_month_fails_clearly_when_blocked(server):
    with requests.Session() as session, pytest.raises(RuntimeError, match="--end"):
        inst.detect_latest_month(session, server, today=date(2030, 1, 1))


def test_download_keeps_no_partial_files_and_reports_failure(server, tmp_path):
    argv = [
        "--start",
        "2016-01",
        "--end",
        "2016-03",
        "--output-dir",
        str(tmp_path),
        "--base-url",
        server,
        "--retries",
        "2",
        "--pause",
        "0",
    ]
    assert inst.main(argv) == 1

    def path(ym):
        return tmp_path / ym[:4] / ym[5:] / f"yellow_tripdata_{ym}.parquet"

    assert path("2016-01").read_bytes() == PUBLISHED["yellow_tripdata_2016-01.parquet"]
    assert path("2016-03").read_bytes() == PUBLISHED["yellow_tripdata_2016-03.parquet"]
    assert not path("2016-02").exists()
    assert not list(tmp_path.rglob("*.part"))

    # Rerun after the network recovers: completed files are skipped, the failed one is fetched.
    FakeTLC.truncate = False
    assert inst.main(argv) == 0
    assert path("2016-02").read_bytes() == PUBLISHED[TRUNCATED]


def test_defaults_start_2016_and_end_at_latest(server, tmp_path, monkeypatch):
    monkeypatch.setattr(inst, "detect_latest_month", lambda session, base_url: (2016, 1))
    args = inst.parse_args(["--output-dir", str(tmp_path), "--base-url", server, "--pause", "0"])
    assert args.start == (2016, 1) and args.end is None
    assert inst.main(["--output-dir", str(tmp_path), "--base-url", server, "--pause", "0"]) == 0
    assert (tmp_path / "2016/01/yellow_tripdata_2016-01.parquet").exists()
