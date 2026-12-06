"""Phần dùng chung của adapter: kết quả, lỗi dead-letter, ép kiểu và đổi giờ về New York."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

from taxi.columns import RAW_TO_CANONICAL

NY = ZoneInfo("America/New_York")
EXCERPT_CHARS = 300

# Cùng tên và thứ tự với `taxi.schema.BASE_COLUMNS` (không import schema để tránh phụ thuộc Spark).
META_COLUMNS = [
    "trip_uid",
    "source",
    "record_version",
    "record_status",
    "updated_at",
    "ingested_at",
    "source_file",
    "source_row",
    "source_period",
]
TRIP_COLUMNS = META_COLUMNS + list(RAW_TO_CANONICAL.values())
ERROR_COLUMNS = ["source", "reason", "detail", "excerpt", "crawled_at", "request_url"]
PORTAL_COLUMNS = ["hour", "zone", "trips", "revenue", "avg_fare", "avg_tip", "layout", "page"]

_MISSING = {"", "n/a", "na", "null", "none", "nan"}
_FLAGS = {"y": "Y", "true": "Y", "1": "Y", "n": "N", "false": "N", "0": "N"}


class AdapterError(ValueError):
    """Bản ghi hỏng: `reason` là mã ngắn, `detail` là mô tả."""

    def __init__(self, reason: str, detail: str):
        super().__init__(f"{reason}: {detail}")
        self.reason = reason
        self.detail = detail


@dataclass
class AdapterResult:
    trips: list[dict] = field(default_factory=list)
    errors: list[dict] = field(default_factory=list)
    portal_rows: list[dict] = field(default_factory=list)


@dataclass(frozen=True)
class Context:
    """Thông tin lấy từ envelope, gắn vào mọi bản ghi sinh ra từ payload."""

    source: str
    crawled_at: str | None
    request_url: str | None
    ingested_at: datetime | None

    @classmethod
    def of(cls, env: dict) -> Context:
        request = env.get("request") or {}
        crawled = env.get("crawled_at")
        try:
            ingested = to_ny(crawled, assume_utc=True)
        except AdapterError:
            ingested = None
        return cls(env.get("source"), crawled, request.get("url"), ingested)

    def error(self, reason: str, detail: str, raw) -> dict:
        if not isinstance(raw, str):
            raw = json.dumps(raw, default=str, ensure_ascii=False)
        return {
            "source": self.source,
            "reason": reason,
            "detail": detail,
            "excerpt": raw[:EXCERPT_CHARS],
            "crawled_at": self.crawled_at,
            "request_url": self.request_url,
        }

    def trip(self, source_file: str | None, row: int, **values) -> dict:
        trip = dict.fromkeys(TRIP_COLUMNS)
        trip.update(
            source=self.source,
            ingested_at=self.ingested_at,
            source_file=source_file,
            source_row=row,
        )
        trip.update(values)
        return trip


def blank(v) -> bool:
    return v is None or (isinstance(v, str) and v.strip().lower() in _MISSING)


def to_float(v, name: str = "value") -> float | None:
    if blank(v):
        return None
    if isinstance(v, bool):
        raise AdapterError("invalid_value", f"{name}={v!r}")
    try:
        return float(str(v).replace(",", "").strip()) if isinstance(v, str) else float(v)
    except (TypeError, ValueError):
        raise AdapterError("invalid_value", f"{name}={v!r}") from None


def to_int(v, name: str = "value") -> int | None:
    f = to_float(v, name)
    if f is None:
        return None
    if f != int(f):
        raise AdapterError("invalid_value", f"{name}={v!r}")
    return int(f)


def cents(v, name: str) -> float | None:
    f = to_float(v, name)
    return None if f is None else round(f / 100, 2)


def to_flag(v) -> str | None:
    if blank(v):
        return None
    flag = _FLAGS.get(str(v).strip().lower())
    if flag is None:
        raise AdapterError("invalid_value", f"store_and_fwd={v!r}")
    return flag


def status_of(v) -> str:
    return "voided" if str(v or "").strip().lower() == "voided" else "active"


def to_ny(v, assume_utc: bool = False) -> datetime | None:
    """ISO-8601 (có hoặc không offset) -> giờ New York không múi giờ."""
    if blank(v):
        return None
    try:
        ts = datetime.fromisoformat(str(v).strip())
    except ValueError:
        raise AdapterError("invalid_value", f"datetime={v!r}") from None
    if ts.tzinfo is None:
        if not assume_utc:
            return ts
        ts = ts.replace(tzinfo=UTC)
    return ts.astimezone(NY).replace(tzinfo=None)


def from_epoch_ms(v, name: str) -> datetime | None:
    ms = to_int(v, name)
    if ms is None:
        return None
    return datetime.fromtimestamp(ms / 1000, tz=NY).replace(tzinfo=None)


def require(values: dict, *names: str) -> None:
    """Thiếu trường bắt buộc (mã chuyến, giờ đón/trả, zone) -> lỗi."""
    missing = [n for n in names if values.get(n) is None]
    if missing:
        raise AdapterError("missing_field", ", ".join(missing))


REQUIRED = ("trip_uid", "pickup_datetime", "dropoff_datetime", "pu_location_id", "do_location_id")
