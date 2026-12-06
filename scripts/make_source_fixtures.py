"""Sinh payload mẫu của 4 nguồn vào tests/fixtures/sources/ (dùng cho test adapter S1).

Lấy vài bản ghi thật trong kho simulator (gồm bản sửa, bản huỷ, bản hỏng) rồi đóng gói bằng đúng
code của simulator. Chạy: PYTHONPATH=src venv/bin/python scripts/make_source_fixtures.py
"""

from __future__ import annotations

import json
from datetime import datetime

import pandas as pd

from project_config import PROJECT_ROOT
from simulator import formats
from simulator.config import load_config
from simulator.store import SourceStore, load_portal

OUT = PROJECT_ROOT / "tests" / "fixtures" / "sources"


def pick(df: pd.DataFrame) -> pd.DataFrame:
    """Một ít bản ghi thường + bản sửa + bản huỷ + bản hỏng."""
    parts = [
        df[(df["version"] == 1) & ~df["corrupt"] & ~df["dup"]].head(5),
        df[(df["version"] > 1) & (df["status"] == "completed")].head(2),
        df[df["status"] == "voided"].head(1),
        df[df["corrupt"]].head(1),
    ]
    return pd.concat(parts).drop_duplicates("rec_key")


def main() -> None:
    cfg = load_config()
    day = cfg.start.date().isoformat()
    for name in ("curb", "cmt", "mh"):
        (OUT / name).mkdir(parents=True, exist_ok=True)
    curb = pick(SourceStore(cfg.store_dir, "curb").day(day))
    for version in ("v2", "v3"):
        page = {
            "api_version": version,
            "request_id": "00000000-0000-0000-0000-000000000000",
            "data": [formats.curb_item(r, version) for r in curb.to_dict("records")],
            "next_cursor": "abc",
            "has_more": True,
        }
        (OUT / "curb" / f"page_{version}.json").write_text(json.dumps(page, indent=1))
    cmt = pick(SourceStore(cfg.store_dir, "cmt").day(day))
    (OUT / "cmt" / "cmt_trips_sample.csv.gz").write_bytes(formats.cmt_csv(cmt, "sample"))
    mh_all = SourceStore(cfg.store_dir, "mh").day(day)
    mh = pd.concat([pick(mh_all[mh_all["vendor_id"] == v]) for v in (6, 7)])
    if (mh["vendor_id"] == 7).sum() == 0:
        # tuần dev chưa có Helix (bắt đầu 2025): đóng gói thử bản ghi Myle dưới dạng Helix
        mh = pd.concat([mh, mh.head(3).assign(vendor_id=7)])
    lines = [formats.mh_trip_event(r) for r in mh.to_dict("records")]
    (OUT / "mh" / "events.txt").write_text("\n".join(lines) + "\n")
    portal = load_portal(cfg.store_dir)
    hour = portal["hour"].min() + pd.Timedelta(hours=8)
    rows = portal[portal["hour"] == hour].sort_values("zone").head(50)
    recent = curb.head(3)
    for layout in (1, 2):
        html = formats.portal_page(hour.to_pydatetime(), rows, recent, 1, 6, layout)
        (OUT / f"portal_layout{layout}.html").write_text(html)
    print(f"fixtures written to {OUT} at {datetime.now():%H:%M:%S}")


if __name__ == "__main__":
    main()
