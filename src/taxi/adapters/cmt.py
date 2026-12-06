"""G2 CMT file drop: CSV gzip (BOM / latin-1), giờ `MM/DD/YYYY hh:mm:ss AM`, quãng đường km."""

from __future__ import annotations

import csv
import gzip
import zlib
from datetime import datetime

from taxi.adapters.common import (
    REQUIRED,
    AdapterError,
    AdapterResult,
    Context,
    blank,
    require,
    status_of,
    to_flag,
    to_float,
    to_int,
)

VENDOR_ID = 1
KM_PER_MILE = 1.609344
US_TIME = "%m/%d/%Y %I:%M:%S %p"
EXCERPT_BYTES = 64
REQUIRED_HEADER = ("TripID", "Rev", "Status", "PickupTime", "DropoffTime", "PU_Zone", "DO_Zone")
MONEY = {
    "fare_amount": "Fare",
    "extra": "Extra",
    "mta_tax": "MTA",
    "tip_amount": "Tip",
    "tolls_amount": "Tolls",
    "improvement_surcharge": "ImpSurch",
    "total_amount": "Total",
    "congestion_surcharge": "Congestion",
    "airport_fee": "AirportFee",
    "cbd_congestion_fee": "CBDFee",
}


def decode(raw: bytes) -> str:
    """Giải nén gzip; thử UTF-8 (bỏ BOM), lỗi thì đọc latin-1."""
    try:
        data = gzip.decompress(raw)
    except (OSError, EOFError, zlib.error) as exc:
        raise AdapterError("invalid_payload", f"gzip: {exc}") from None
    try:
        return data.decode("utf-8-sig")
    except UnicodeDecodeError:
        return data.decode("latin-1")


def us_time(v, name: str) -> datetime | None:
    if blank(v):
        return None
    try:
        return datetime.strptime(v.strip(), US_TIME)
    except ValueError:
        raise AdapterError("invalid_value", f"{name}={v!r}") from None


def parse_row(rec: dict, ctx: Context, file_name: str | None, row: int) -> dict:
    km = to_float(rec["Dist_km"], "Dist_km")
    values = {
        "trip_uid": rec["TripID"].strip() or None,
        "record_version": to_int(rec["Rev"], "Rev"),
        "record_status": status_of(rec["Status"]),
        "updated_at": us_time(rec.get("UpdatedAt"), "UpdatedAt"),
        "vendor_id": VENDOR_ID,
        "pickup_datetime": us_time(rec["PickupTime"], "PickupTime"),
        "dropoff_datetime": us_time(rec["DropoffTime"], "DropoffTime"),
        "pu_location_id": to_int(rec["PU_Zone"], "PU_Zone"),
        "do_location_id": to_int(rec["DO_Zone"], "DO_Zone"),
        "passenger_count": to_int(rec.get("Pax"), "Pax"),
        "trip_distance": None if km is None else round(km / KM_PER_MILE, 2),
        "ratecode_id": to_int(rec.get("RateCode"), "RateCode"),
        "store_and_fwd_flag": to_flag(rec.get("StoreFwd")),
        "payment_type": to_int(rec.get("PayType"), "PayType"),
        **{col: to_float(rec.get(name), name) for col, name in MONEY.items()},
    }
    require(values, *REQUIRED)
    return ctx.trip(file_name, row, **values)


def parse(raw: bytes, ctx: Context, file_name: str | None) -> AdapterResult:
    result = AdapterResult()
    try:
        text = decode(raw)
    except AdapterError as exc:
        result.errors.append(ctx.error(exc.reason, exc.detail, repr(raw[:EXCERPT_BYTES])))
        return result
    rows = csv.reader(text.splitlines())
    header = next(rows, [])
    if not set(REQUIRED_HEADER) <= set(header):
        result.errors.append(ctx.error("invalid_payload", "header CSV không đúng", text))
        return result
    records = (values for values in rows if any(v.strip() for v in values))
    for row, values in enumerate(records):
        line = ",".join(values)
        if len(values) != len(header):
            detail = f"{len(values)} cột, cần {len(header)}"
            result.errors.append(ctx.error("column_count", detail, line))
            continue
        try:
            rec = dict(zip(header, values, strict=True))
            result.trips.append(parse_row(rec, ctx, file_name, row))
        except AdapterError as exc:
            result.errors.append(ctx.error(exc.reason, exc.detail, line))
    return result
