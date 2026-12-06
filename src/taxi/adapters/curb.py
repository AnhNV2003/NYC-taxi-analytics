"""G1 Curb REST: trang JSON `{api_version, data[...]}`, tiền theo cent, giờ ISO có offset."""

from __future__ import annotations

import json

from taxi.adapters.common import (
    REQUIRED,
    AdapterError,
    AdapterResult,
    Context,
    cents,
    require,
    status_of,
    to_flag,
    to_float,
    to_int,
    to_ny,
)

VENDOR_ID = 2
# api_version -> (khoá giờ trong pickup/dropoff, khối tiền, khoá giá cước)
VERSIONS = {"v2": ("time", "fare", "base_cents"), "v3": ("at", "charges", "fare_cents")}
MONEY_CENTS = {
    "extra": "extra_cents",
    "mta_tax": "mta_tax_cents",
    "tip_amount": "tip_cents",
    "tolls_amount": "tolls_cents",
    "improvement_surcharge": "improvement_cents",
    "total_amount": "total_cents",
    "congestion_surcharge": "congestion_cents",
    "airport_fee": "airport_cents",
    "cbd_congestion_fee": "cbd_fee_cents",
}


def _obj(item: dict, key: str) -> dict:
    v = item.get(key)
    if v is None:
        return {}
    if not isinstance(v, dict):
        raise AdapterError("invalid_value", f"{key} không phải object")
    return v


def _stop(item: dict, key: str, time_key: str) -> tuple:
    stop = _obj(item, key)
    loc = stop.get("location") or {}
    return to_ny(stop.get(time_key)), to_int(loc.get("zone_id"), f"{key}.zone_id")


def parse_item(item: dict, version: str, ctx: Context, row: int) -> dict:
    if not isinstance(item, dict):
        raise AdapterError("invalid_value", "item không phải object")
    time_key, money_key, fare_key = VERSIONS[version]
    pickup, pu = _stop(item, "pickup", time_key)
    dropoff, do = _stop(item, "dropoff", time_key)
    money = _obj(item, money_key)
    trip_id = item.get("trip_id")
    values = {
        "trip_uid": None if trip_id in (None, "") else str(trip_id),
        "record_version": to_int(item.get("version"), "version"),
        "record_status": status_of(item.get("status")),
        "updated_at": to_ny(item.get("updated_at")),
        "vendor_id": to_int(_obj(item, "vendor").get("id"), "vendor.id") or VENDOR_ID,
        "pickup_datetime": pickup,
        "dropoff_datetime": dropoff,
        "pu_location_id": pu,
        "do_location_id": do,
        "passenger_count": to_int(item.get("passengers"), "passengers"),
        "trip_distance": to_float(_obj(item, "distance").get("value"), "distance"),
        "ratecode_id": to_int(item.get("rate_code"), "rate_code"),
        "store_and_fwd_flag": to_flag(item.get("store_and_forward")),
        "payment_type": to_int(_obj(item, "payment").get("type_code"), "payment.type_code"),
        "fare_amount": cents(money.get(fare_key), fare_key),
        **{col: cents(money.get(key), key) for col, key in MONEY_CENTS.items()},
    }
    require(values, *REQUIRED)
    return ctx.trip(ctx.request_url, row, **values)


def parse(payload: str, ctx: Context) -> AdapterResult:
    result = AdapterResult()
    try:
        page = json.loads(payload)
    except ValueError as exc:
        result.errors.append(ctx.error("invalid_json", str(exc), payload))
        return result
    if not isinstance(page, dict) or not isinstance(page.get("data"), list):
        result.errors.append(ctx.error("invalid_payload", "thiếu mảng data", payload))
        return result
    version = page.get("api_version")
    if version not in VERSIONS:
        result.errors.append(ctx.error("unknown_api_version", repr(version), payload))
        return result
    for row, item in enumerate(page["data"]):
        try:
            result.trips.append(parse_item(item, version, ctx, row))
        except AdapterError as exc:
            result.errors.append(ctx.error(exc.reason, exc.detail, item))
    return result
