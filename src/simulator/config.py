"""Đọc conf/simulator.yaml + .env thành một đối tượng cấu hình."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

import yaml

from project_config import DATASET_DIR, PROJECT_ROOT, SIM_END, SIM_SPEEDUP, SIM_START

DEFAULT_CONFIG = PROJECT_ROOT / "conf" / "simulator.yaml"
SOURCES = ("curb", "cmt", "mh")


@dataclass(frozen=True)
class SimConfig:
    start: datetime
    end: datetime
    speedup: float
    seed: int
    store_dir: Path
    dataset_dir: Path
    raw: dict = field(repr=False)

    @property
    def publish_end(self) -> datetime:
        """Đồng hồ chạy thêm `drain_hours` sau SIM_END để mọi chuyến kịp được công bố."""
        return self.end + timedelta(hours=self.raw.get("drain_hours", 0))

    def vendor_source(self, vendor_id: int) -> str:
        for name in SOURCES:
            if vendor_id in self.raw["sources"][name]:
                return name
        return self.raw["sources"]["default"]

    def __getitem__(self, key: str):
        return self.raw[key]


def load_config(path: str | Path = DEFAULT_CONFIG) -> SimConfig:
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    return SimConfig(
        start=datetime.fromisoformat(SIM_START),
        end=datetime.fromisoformat(SIM_END),
        speedup=SIM_SPEEDUP,
        seed=int(raw["seed"]),
        store_dir=Path(os.environ.get("SIM_STORE_DIR", PROJECT_ROOT / "dataset" / "sim_store")),
        dataset_dir=DATASET_DIR,
        raw=raw,
    )
