"""Adapter S1: envelope crawl (Kafka `raw.*`) -> chuyến chuẩn R1, dead-letter, số liệu portal.

Thuần Python (không Spark) để dùng được trong crawler, test và `mapInPandas` (xem `spark.py`).
"""

from __future__ import annotations

import base64
import binascii

from taxi.adapters import cmt, curb, mh, portal
from taxi.adapters.common import (
    ERROR_COLUMNS,
    PORTAL_COLUMNS,
    TRIP_COLUMNS,
    AdapterResult,
    Context,
)

__all__ = ["ERROR_COLUMNS", "PORTAL_COLUMNS", "TRIP_COLUMNS", "AdapterResult", "parse_envelope"]
SOURCES = ("curb", "cmt", "mh", "portal")


def _payload_bytes(env: dict) -> bytes:
    payload = env.get("payload")
    if not isinstance(payload, str):
        raise ValueError("payload không phải chuỗi")
    if env.get("payload_encoding") == "base64":
        return base64.b64decode(payload, validate=True)
    return payload.encode("utf-8")


def parse_envelope(env: dict) -> AdapterResult:
    """Chuyển một envelope thành chuyến chuẩn; mọi thứ hỏng đi vào `errors`, không ném lỗi."""
    if not isinstance(env, dict):
        ctx = Context(None, None, None, None)
        return AdapterResult(errors=[ctx.error("invalid_envelope", "không phải object", env)])
    ctx = Context.of(env)
    source = env.get("source")
    if source not in SOURCES:
        return AdapterResult(errors=[ctx.error("unknown_source", repr(source), env)])
    try:
        raw = _payload_bytes(env)
    except (ValueError, binascii.Error) as exc:
        return AdapterResult(errors=[ctx.error("invalid_payload", str(exc), env)])
    try:
        if source == "cmt":
            return cmt.parse(raw, ctx, env.get("file_name") or ctx.request_url)
        text = raw.decode("utf-8", errors="replace")
        if source == "curb":
            return curb.parse(text, ctx)
        if source == "mh":
            return mh.parse(text, ctx, env.get("event"))
        return portal.parse(text, ctx, env.get("page"), env.get("hour"))
    except Exception as exc:  # lưới an toàn: một payload lạ không được làm chết job
        return AdapterResult(errors=[ctx.error("adapter_exception", repr(exc), env)])
