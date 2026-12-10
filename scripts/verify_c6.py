"""Kiểm chứng C6 (catch-up) cho crawler curb với một simulator riêng, không đụng Kafka/ES đang chạy.

1. Crawler chạy `--warm` giây thật, rồi tắt trong `--outage-hours` giờ ảo, bật lại với checkpoint cũ
   và chạy tới khi hết job kéo bù.
2. So tập `trip_uid` đã kéo với ground truth: mọi chuyến thiếu phải nằm trong một khoảng đã báo
   `crawler-gaps` (chỉ xảy ra khi outage vượt hạn lưu 72 giờ ảo); ngoài ra phải 0 thiếu.

Chạy (simulator riêng ở cổng 8010, tốc độ cao):
  SIM_URL=http://localhost:8010 python scripts/verify_c6.py --outage-hours 24
"""

from __future__ import annotations

import argparse
import json
import sys
import threading
import time
from datetime import datetime, timedelta

import pyarrow.parquet as pq

from crawler import base
from simulator.config import load_config

SETTLE = timedelta(minutes=15)


class MemoryCheckpoint:
    """Checkpoint trong bộ nhớ, dùng chung giữa hai lần chạy (giả lập restart)."""

    store: dict = {}

    def __init__(self, crawler_id: str):
        self.crawler_id = crawler_id

    def load(self) -> dict:
        return json.loads(self.store.get(self.crawler_id, "{}"))

    def save(self, state: dict) -> None:
        self.store[self.crawler_id] = json.dumps(state)


class MemorySink:
    """Thay Kafka/ES: gom trip_uid đã kéo và các gap được báo."""

    def __init__(self):
        self.ids: set[str] = set()
        self.gaps: list[dict] = []
        self.payloads = 0

    def send(self, topic: str, key_: str, env: dict) -> None:
        self.payloads += 1
        try:
            items = json.loads(env["payload"]).get("data", [])
        except ValueError:
            return
        self.ids.update(i["trip_id"] for i in items if isinstance(i, dict) and i.get("trip_id"))

    def flush(self) -> None:
        pass

    def index(self, index: str, doc: dict, doc_id: str | None = None, durable: bool = False):
        if index == "crawler-gaps":
            self.gaps.append(doc)


def clock(http) -> datetime:
    return base.virtual_now(http)


def run_for(crawler, seconds: float | None = None, until=None) -> None:
    thread = threading.Thread(target=crawler.run, kwargs={"metrics_every": 3600}, daemon=True)
    thread.start()
    started = time.monotonic()
    while True:
        time.sleep(1)
        if seconds is not None and time.monotonic() - started >= seconds:
            break
        if until is not None and until():
            break
    crawler.stop.set()
    thread.join(timeout=120)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--outage-hours", type=float, default=24)
    parser.add_argument("--warm", type=float, default=30, help="giây thật chạy trước khi tắt")
    parser.add_argument("--timeout", type=float, default=900)
    args = parser.parse_args()

    from crawler.sources import CurbCrawler

    base.Checkpoint = MemoryCheckpoint
    sink = MemorySink()
    first = CurbCrawler(sink, "c6-verify")
    run_for(first, seconds=args.warm)
    stopped = clock(first.http)
    resume = stopped + timedelta(hours=args.outage_hours)
    print(f"tắt lúc {stopped}, chờ tới {resume}", flush=True)
    while clock(first.http) < resume:
        time.sleep(2)

    second = CurbCrawler(sink, "c6-verify")
    started = time.monotonic()

    def caught_up() -> bool:
        state = json.loads(MemoryCheckpoint.store.get("c6-verify", "{}"))
        last = state.get("last_crawl_virtual")
        if time.monotonic() - started > args.timeout:
            return True
        return bool(last) and datetime.fromisoformat(last) > resume and not state.get("catchup")

    run_for(second, until=caught_up)
    state = json.loads(MemoryCheckpoint.store["c6-verify"])
    end = datetime.fromisoformat(state["last_crawl_virtual"]) - SETTLE

    cfg = load_config()
    truth = pq.read_table(
        sorted(cfg.store_dir.joinpath("truth").glob("*.parquet")),
        columns=["trip_uid", "source", "first_available_at", "any_corrupt"],
    ).to_pandas()
    truth = truth[(truth["source"] == "curb") & (truth["first_available_at"] <= end)]
    expected = truth[~truth["any_corrupt"]]
    missing = expected[~expected["trip_uid"].isin(sink.ids)]
    gaps = [
        (datetime.fromisoformat(g["gap_start"]), datetime.fromisoformat(g["gap_end"]))
        for g in sink.gaps
    ]

    def in_gap(ts) -> bool:
        return any(a <= ts <= b for a, b in gaps)

    unexplained = missing[~missing["first_available_at"].map(in_gap)]
    report = {
        "outage_hours": args.outage_hours,
        "stopped_at": stopped.isoformat(),
        "resumed_at": resume.isoformat(),
        "checked_until": end.isoformat(),
        "expected": len(expected),
        "crawled": int(expected["trip_uid"].isin(sink.ids).sum()),
        "missing": len(missing),
        "missing_unexplained": len(unexplained),
        "gaps": [{"start": a.isoformat(), "end": b.isoformat()} for a, b in gaps],
        "catchup_left": len(state.get("catchup", [])),
    }
    print(json.dumps(report, indent=2))
    return 0 if report["missing_unexplained"] == 0 and not report["catchup_left"] else 1


if __name__ == "__main__":
    sys.exit(main())
