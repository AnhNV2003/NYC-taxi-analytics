"""Tiện ích dùng chung cho các job batch."""

from __future__ import annotations

from datetime import UTC, datetime

# Tắt thanh tiến trình console để log của job chạy nền dễ đọc
JOB_CONFIGS = {"spark.ui.showConsoleProgress": "false"}


def default_run_id(prefix: str) -> str:
    return f"{prefix}-{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
