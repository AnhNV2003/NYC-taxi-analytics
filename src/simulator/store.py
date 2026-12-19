"""Đọc kho đã materialize theo cửa sổ thời gian công bố (`available_at`)."""

from __future__ import annotations

import base64
from collections import OrderedDict
from collections.abc import Callable
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq


def encode_cursor(available_at: pd.Timestamp, rec_key: str) -> str:
    raw = f"{int(available_at.value // 1000)}|{rec_key}"
    return base64.urlsafe_b64encode(raw.encode()).decode().rstrip("=")


def decode_cursor(cursor: str) -> tuple[pd.Timestamp, str]:
    raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)).decode()
    micros, rec_key = raw.split("|", 1)
    return pd.Timestamp(int(micros), unit="us"), rec_key


class SourceStore:
    """Bản ghi của một nguồn, cache vài ngày gần nhất trong RAM."""

    # 4 ngày lịch đủ phủ retention 72h của curb; mỗi ngày curb ~25 MB, cmt ~9 MB
    def __init__(self, root: Path, source: str, cache_days: int = 4):
        self.dir = root / source
        self.cache_days = cache_days
        self._cache: OrderedDict[str, pd.DataFrame] = OrderedDict()

    def day(self, day: str) -> pd.DataFrame:
        if day in self._cache:
            self._cache.move_to_end(day)
            return self._cache[day]
        folder = self.dir / f"date={day}"
        files = sorted(folder.glob("*.parquet")) if folder.is_dir() else []
        if files:
            df = pd.concat([pq.read_table(f).to_pandas() for f in files], ignore_index=True)
            df = df.sort_values(["available_at", "rec_key"]).reset_index(drop=True)
        else:
            df = pd.DataFrame()
        self._cache[day] = df
        if len(self._cache) > self.cache_days:
            self._cache.popitem(last=False)
        return df

    def window(
        self,
        lower: datetime,
        upper: datetime,
        after: tuple[pd.Timestamp, str] | None = None,
        limit: int | None = None,
        predicate: Callable[[pd.DataFrame], pd.Series] | None = None,
    ) -> pd.DataFrame:
        """Bản ghi có lower <= available_at <= upper và đứng sau `after` (cursor)."""
        if after is not None:
            lower = max(lower, after[0].to_pydatetime())
        if lower > upper:
            return pd.DataFrame()
        frames, day, found = [], lower.date(), 0
        while day <= upper.date():
            df = self.day(day.isoformat())
            if not df.empty:
                mask = (df["available_at"] >= lower) & (df["available_at"] <= upper)
                if after is not None:
                    ts, key = after
                    mask &= (df["available_at"] > ts) | (
                        (df["available_at"] == ts) & (df["rec_key"] > key)
                    )
                if predicate is not None:
                    mask &= predicate(df)
                frames.append(df[mask])
                # đếm sau khi lọc: cursor ở cuối một ngày đông vẫn phải sang được ngày sau
                found += int(mask.sum())
                if limit and found >= limit:
                    break
            day += timedelta(days=1)
        if not frames:
            return pd.DataFrame()
        out = pd.concat(frames, ignore_index=True)
        return out.head(limit) if limit else out


def load_truth(root: Path) -> pd.DataFrame:
    files = sorted((root / "truth").glob("*.parquet"))
    return pd.concat([pq.read_table(f).to_pandas() for f in files], ignore_index=True)


def load_portal(root: Path) -> pd.DataFrame:
    files = sorted((root / "portal").glob("*.parquet"))
    return pd.concat([pq.read_table(f).to_pandas() for f in files], ignore_index=True)
