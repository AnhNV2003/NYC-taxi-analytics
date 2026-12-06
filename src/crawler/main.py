"""Chạy các crawler, mỗi crawler một thread: `python -m crawler.main [--only curb,cmt]`."""

from __future__ import annotations

import argparse
import logging
import signal
import threading
from datetime import datetime

from crawler.base import Sink
from crawler.sources import CRAWLERS


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--only", default=",".join(CRAWLERS), help="Danh sách nguồn, cách nhau dấu phẩy"
    )
    parser.add_argument("--curb-backfill", nargs=2, type=datetime.fromisoformat)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    if args.curb_backfill:
        start, end = args.curb_backfill
        if start.tzinfo or end.tzinfo or start > end:
            parser.error("Mốc backfill phải là giờ New York dạng ISO theo thứ tự")
        crawler = CRAWLERS["curb"](Sink(), "curb-backfill")
        print("Bản ghi đã kéo bù:", crawler.recover(start, end))
        return
    # Mỗi checkpoint chỉ nhận kết quả giao Kafka của nguồn tương ứng.
    crawlers = [CRAWLERS[name](Sink()) for name in args.only.split(",")]
    threads = [threading.Thread(target=c.run, name=c.crawler_id, daemon=True) for c in crawlers]

    def shutdown(*_):
        for c in crawlers:
            c.stop.set()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    for crawler in crawlers:
        crawler.sink.flush()


if __name__ == "__main__":
    main()
