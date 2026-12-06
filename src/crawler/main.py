"""Chạy các crawler, mỗi crawler một thread: `python -m crawler.main [--only curb,cmt]`."""

from __future__ import annotations

import argparse
import logging
import signal
import threading

from crawler.base import Sink
from crawler.sources import CRAWLERS


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--only", default=",".join(CRAWLERS), help="Danh sách nguồn, cách nhau dấu phẩy"
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    sink = Sink()
    crawlers = [CRAWLERS[name](sink) for name in args.only.split(",")]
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
    sink.flush()


if __name__ == "__main__":
    main()
