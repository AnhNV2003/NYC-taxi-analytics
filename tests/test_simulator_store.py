from __future__ import annotations

from datetime import datetime

import pandas as pd

from simulator.store import SourceStore


def _write_day(root, day: str, times: list[str]) -> None:
    folder = root / "curb" / f"date={day}"
    folder.mkdir(parents=True)
    df = pd.DataFrame(
        {
            "available_at": pd.to_datetime(times),
            "rec_key": [f"k{i:05d}" for i in range(len(times))],
        }
    )
    df.to_parquet(folder / "part.parquet")


def test_window_crosses_busy_day_boundary(tmp_path):
    # ngày đầu rất đông, cursor nằm ở bản ghi cuối ngày: trang sau phải lấy được ngày kế tiếp
    busy = [f"2023-09-01 {h:02d}:{m:02d}:00" for h in range(24) for m in range(60)] * 10
    _write_day(tmp_path, "2023-09-01", sorted(busy))
    _write_day(tmp_path, "2023-09-02", ["2023-09-02 00:00:05", "2023-09-02 00:01:00"])
    store = SourceStore(tmp_path, "curb")
    first = store.day("2023-09-01").iloc[-1]
    after = (first["available_at"], first["rec_key"])
    out = store.window(datetime(2023, 9, 1), datetime(2023, 9, 2, 1), after, limit=100)
    assert list(out["available_at"].dt.day) == [2, 2]
