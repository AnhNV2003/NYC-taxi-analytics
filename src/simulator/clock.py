"""Đồng hồ ảo dùng chung cho mọi nguồn.

giờ ảo = mốc bắt đầu + (giờ thật − lúc khởi động) × SIM_SPEEDUP, dừng ở SIM_END + drain.
Mốc được lưu ra file. Tắt simulator đúng cách thì đồng hồ dừng (`paused_at`) và chạy tiếp từ đó khi
bật lại; simulator chết đột ngột thì đồng hồ vẫn trôi theo giờ thật.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path


@dataclass
class VirtualClock:
    origin_virtual: datetime
    origin_real: float
    speedup: float
    end: datetime

    def now(self, real: float | None = None) -> datetime:
        real = time.time() if real is None else real
        virtual = self.origin_virtual + timedelta(seconds=(real - self.origin_real) * self.speedup)
        return min(virtual, self.end)

    def to_dict(self) -> dict:
        return {
            "virtual_now": self.now().isoformat(),
            "origin_virtual": self.origin_virtual.isoformat(),
            "origin_real": self.origin_real,
            "speedup": self.speedup,
            "end": self.end.isoformat(),
            "finished": self.now() >= self.end,
        }

    def save(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(self.to_dict()), encoding="utf-8")

    def pause(self, path: Path) -> None:
        """Ghi giờ ảo lúc tắt để lần bật sau chạy tiếp từ đây."""
        data = {**self.to_dict(), "paused_at": self.now().isoformat()}
        path.write_text(json.dumps(data), encoding="utf-8")

    @classmethod
    def load_or_start(
        cls, path: Path, start: datetime, end: datetime, speedup: float, at: datetime | None = None
    ) -> VirtualClock:
        """Đọc mốc đã lưu; `at` (hoặc chưa có file) thì bắt đầu mới tại `at` / `start`."""
        if at is None and path.is_file():
            data = json.loads(path.read_text(encoding="utf-8"))
            old = cls(
                datetime.fromisoformat(data["origin_virtual"]),
                float(data["origin_real"]),
                float(data["speedup"]),
                datetime.fromisoformat(data["end"]),
            )
            paused = data.get("paused_at")
            if not paused and old.speedup == speedup and old.end == end:
                return old
            # vừa tạm dừng, hoặc đổi tốc độ / mốc kết thúc: giữ giờ ảo, tính lại mốc
            at = min(datetime.fromisoformat(paused) if paused else old.now(), end)
        clock = cls(at or start, time.time(), speedup, end)
        clock.save(path)
        return clock
