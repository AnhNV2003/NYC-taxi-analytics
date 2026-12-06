"""G3 Myle/Helix push: mỗi event `trip` là XML (Myle, vendor 6) hoặc JSON một dòng (Helix, 7)."""

from __future__ import annotations

import json
import xml.etree.ElementTree as ET

from taxi.adapters.common import (
    REQUIRED,
    AdapterError,
    AdapterResult,
    Context,
    from_epoch_ms,
    require,
    status_of,
    to_float,
    to_int,
    to_ny,
)

MYLE, HELIX = 6, 7
# cột tiền chuẩn -> thẻ XML Myle = khoá `amounts` Helix (dollar)
MONEY_KEYS = {
    "fare_amount": "fare",
    "extra": "extra",
    "mta_tax": "mta",
    "tip_amount": "tip",
    "tolls_amount": "tolls",
    "improvement_surcharge": "improvement",
    "total_amount": "total",
    "congestion_surcharge": "congestion",
    "airport_fee": "airport",
    "cbd_congestion_fee": "cbd",
}


def parse_myle(text: str) -> dict:
    try:
        root = ET.fromstring(text)
    except ET.ParseError as exc:
        raise AdapterError("invalid_xml", str(exc)) from None
    if root.tag != "trip":
        raise AdapterError("invalid_xml", f"thẻ gốc <{root.tag}>")
    pickup = root.find("pickup")
    dropoff = root.find("dropoff")
    pickup = {} if pickup is None else pickup.attrib
    dropoff = {} if dropoff is None else dropoff.attrib
    payment = root.find("payment")

    def text_of(tag: str) -> str | None:
        node = root.find(tag)
        return None if node is None else node.text

    return {
        "trip_uid": root.get("id") or None,
        "record_version": to_int(root.get("version"), "version"),
        "record_status": status_of(root.get("status")),
        "updated_at": to_ny(root.get("updated")),
        "vendor_id": MYLE,
        "pickup_datetime": to_ny(pickup.get("at")),
        "dropoff_datetime": to_ny(dropoff.get("at")),
        "pu_location_id": to_int(pickup.get("zone"), "pickup.zone"),
        "do_location_id": to_int(dropoff.get("zone"), "dropoff.zone"),
        "passenger_count": to_int(text_of("riders"), "riders"),
        "trip_distance": to_float(text_of("miles"), "miles"),
        "ratecode_id": to_int(text_of("rate"), "rate"),
        "payment_type": to_int(None if payment is None else payment.get("code"), "payment"),
        **{col: to_float(text_of(tag), tag) for col, tag in MONEY_KEYS.items()},
    }


def parse_helix(text: str) -> dict:
    try:
        obj = json.loads(text)
    except ValueError as exc:
        raise AdapterError("invalid_json", str(exc)) from None
    if not isinstance(obj, dict):
        raise AdapterError("invalid_json", "event không phải object")
    amounts = obj.get("amounts") or {}
    trip_id = obj.get("tripId")
    return {
        "trip_uid": None if trip_id in (None, "") else str(trip_id),
        "record_version": to_int(obj.get("rev"), "rev"),
        "record_status": status_of(obj.get("state")),
        "updated_at": from_epoch_ms(obj.get("updatedMs"), "updatedMs"),
        "vendor_id": HELIX,
        "pickup_datetime": from_epoch_ms(obj.get("pickupMs"), "pickupMs"),
        "dropoff_datetime": from_epoch_ms(obj.get("dropoffMs"), "dropoffMs"),
        "pu_location_id": to_int(obj.get("puZone"), "puZone"),
        "do_location_id": to_int(obj.get("doZone"), "doZone"),
        "passenger_count": to_int(obj.get("pax"), "pax"),
        "trip_distance": to_float(obj.get("miles"), "miles"),
        "ratecode_id": to_int(obj.get("rateCode"), "rateCode"),
        "payment_type": to_int(obj.get("payCode"), "payCode"),
        **{col: to_float(amounts.get(key), key) for col, key in MONEY_KEYS.items()},
    }


def parse(payload: str, ctx: Context, event: str | None) -> AdapterResult:
    result = AdapterResult()
    if event not in (None, "trip"):
        return result  # heartbeat, driver_status, system_notice: không phải chuyến đi
    text = payload.strip()
    try:
        if text.startswith("<"):
            values = parse_myle(text)
        elif text.startswith("{"):
            values = parse_helix(text)
        else:
            raise AdapterError("unknown_format", "không phải XML/JSON")
        require(values, *REQUIRED)
    except AdapterError as exc:
        result.errors.append(ctx.error(exc.reason, exc.detail, payload))
        return result
    result.trips.append(ctx.trip(ctx.request_url, 0, **values))
    return result
