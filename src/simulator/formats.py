"""Đóng gói bản ghi theo định dạng riêng của từng nguồn, kèm trường rác và lỗi (mục 3.2).

Mọi lựa chọn "ngẫu nhiên" ở đây tất định theo `rec_key`, nên cùng bản ghi luôn ra cùng payload.
"""

from __future__ import annotations

import csv
import gzip
import io
import json
import math
import zlib
from datetime import datetime
from xml.sax.saxutils import quoteattr
from zoneinfo import ZoneInfo

import pandas as pd

NY = ZoneInfo("America/New_York")
PAYMENT_METHOD = {0: "flex", 1: "card", 2: "cash", 3: "no_charge", 4: "dispute", 5: "unknown"}


def unit(key: str, salt: str) -> float:
    """Số giả ngẫu nhiên trong [0, 1) tất định theo khoá."""
    return zlib.crc32(f"{salt}:{key}".encode()) / 2**32


def _num(v) -> float | None:
    if v is None or (isinstance(v, float) and math.isnan(v)) or pd.isna(v):
        return None
    return float(v)


def _int(v) -> int | None:
    f = _num(v)
    return None if f is None else int(f)


def iso_ny(ts) -> str | None:
    """Giờ New York (naive) -> ISO-8601 có offset -04:00 / -05:00."""
    if ts is None or pd.isna(ts):
        return None
    return pd.Timestamp(ts).to_pydatetime().replace(tzinfo=NY).isoformat()


def epoch_ms(ts) -> int | None:
    if ts is None or pd.isna(ts):
        return None
    return int(pd.Timestamp(ts).to_pydatetime().replace(tzinfo=NY).timestamp() * 1000)


def _messy_number(v, key: str, salt: str):
    """Số đôi khi thành chuỗi, 'N/A' hoặc rỗng."""
    u = unit(key, salt)
    if v is None:
        return "N/A" if u < 0.5 else None
    if u < 0.15:
        return str(v)
    return v


def _messy_flag(v, key: str):
    if v is None or pd.isna(v):
        return None
    yes = str(v).upper() == "Y"
    u = unit(key, "flag")
    if u < 0.3:
        return yes
    if u < 0.5:
        return int(yes)
    return "Y" if yes else "N"


def _text(v) -> str:
    return "" if v is None else str(v)


def _cents(v) -> int | None:
    f = _num(v)
    return None if f is None else int(round(f * 100))


# ---------------------------------------------------------------- G1 Curb REST (JSON lồng nhau)
def curb_item(r: dict, api_version: str) -> dict:
    key = r["rec_key"]
    pickup_key, dropoff_key = ("time", "time") if api_version == "v2" else ("at", "at")
    money = {
        "base_cents" if api_version == "v2" else "fare_cents": _cents(r["fare_amount"]),
        "extra_cents": _cents(r["extra"]),
        "mta_tax_cents": _cents(r["mta_tax"]),
        "tip_cents": _cents(r["tip_amount"]),
        "tolls_cents": _cents(r["tolls_amount"]),
        "improvement_cents": _cents(r["improvement_surcharge"]),
        "congestion_cents": _cents(r["congestion_surcharge"]),
        "airport_cents": _cents(r["airport_fee"]),
        "total_cents": _cents(r["total_amount"]),
    }
    if api_version == "v3":
        money["cbd_fee_cents"] = _cents(r["cbd_congestion_fee"])
    item = {
        "trip_id": r["trip_uid"],
        "version": int(r["version"]),
        "status": r["status"],
        "updated_at": iso_ny(r["updated_at"]),
        "vendor": {"id": _int(r["vendor_id"]), "name": "Curb Mobility"},
        "pickup": {
            pickup_key: iso_ny(r["pickup_datetime"]),
            "location": {"zone_id": _int(r["pu_location_id"])},
        },
        "dropoff": {
            dropoff_key: iso_ny(r["dropoff_datetime"]),
            "location": {"zone_id": _int(r["do_location_id"])},
        },
        "passengers": _messy_number(_int(r["passenger_count"]), key, "pax"),
        "distance": {"value": _messy_number(_num(r["trip_distance"]), key, "dist"), "unit": "mi"},
        "rate_code": _int(r["ratecode_id"]),
        "store_and_forward": _messy_flag(r["store_and_fwd_flag"], key),
        "payment": {
            "type_code": _int(r["payment_type"]),
            "method": PAYMENT_METHOD.get(_int(r["payment_type"]), "unknown"),
        },
        "fare" if api_version == "v2" else "charges": money,
        # ---- rác: legacy, reserved, link, A/B test, khuyến mãi
        "fare_amt_legacy": f"${_num(r['fare_amount']) or 0:,.2f}",
        "reserved_1": None,
        "reserved_2": "",
        "_links": {"self": f"/curb/{api_version}/trips/{r['trip_uid']}"},
        "experiment_flags": {"surge_ui": unit(key, "ab") < 0.5, "bucket": int(unit(key, "b") * 10)},
    }
    if unit(key, "promo") < 0.1:
        item["promotions"] = [{"code": "RIDE10", "discount_pct": 10, "banner": "<b>10% off!</b>"}]
    if r.get("corrupt"):
        # hỏng có chủ đích: mất mốc thời gian bắt buộc
        item["pickup"] = {"location": {"zone_id": "??"}}
    return item


# ---------------------------------------------------------------- G2 CMT file drop (CSV.gz)
CMT_HEADER = [
    "TripID",
    "Rev",
    "Status",
    "UpdatedAt",
    "PickupTime",
    "DropoffTime",
    "PU_Zone",
    "DO_Zone",
    "Pax",
    "Dist_km",
    "RateCode",
    "StoreFwd",
    "PayType",
    "Fare",
    "Extra",
    "MTA",
    "Tip",
    "Tolls",
    "ImpSurch",
    "Congestion",
    "AirportFee",
    "CBDFee",
    "Total",
    "internal_code",
    "reserved_1",
    "",
]
KM_PER_MILE = 1.609344


def _us_time(ts) -> str:
    if ts is None or pd.isna(ts):
        return ""
    return pd.Timestamp(ts).strftime("%m/%d/%Y %I:%M:%S %p")


def _fmt(v) -> str:
    f = _num(v)
    return "" if f is None else f"{f:.2f}"


def cmt_csv(rows: pd.DataFrame, name: str) -> bytes:
    """CSV gzip; thỉnh thoảng có BOM, encoding latin-1, dòng thiếu cột."""
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\r\n")
    writer.writerow(CMT_HEADER)
    for r in rows.to_dict("records"):
        dist = _num(r["trip_distance"])
        line = [
            r["trip_uid"],
            int(r["version"]),
            r["status"].upper(),
            _us_time(r["updated_at"]),
            _us_time(r["pickup_datetime"]),
            _us_time(r["dropoff_datetime"]),
            _int(r["pu_location_id"]) or "",
            _int(r["do_location_id"]) or "",
            _text(_int(r["passenger_count"])),
            "" if dist is None else f"{dist * KM_PER_MILE:.3f}",
            _text(_int(r["ratecode_id"])),
            r["store_and_fwd_flag"] or "",
            _text(_int(r["payment_type"])),
            _fmt(r["fare_amount"]),
            _fmt(r["extra"]),
            _fmt(r["mta_tax"]),
            _fmt(r["tip_amount"]),
            _fmt(r["tolls_amount"]),
            _fmt(r["improvement_surcharge"]),
            _fmt(r["congestion_surcharge"]),
            _fmt(r["airport_fee"]),
            _fmt(r["cbd_congestion_fee"]),
            _fmt(r["total_amount"]),
            "Zoné-" + str(int(unit(r["rec_key"], "ic") * 90) + 10),
            "",
            "",
        ]
        if r.get("corrupt"):
            line = line[:9]  # dòng thiếu cột
        writer.writerow(line)
    text = buf.getvalue()
    latin = unit(name, "enc") < 0.05
    if unit(name, "bom") < 0.05 and not latin:
        text = "﻿" + text
    return gzip.compress(text.encode("latin-1" if latin else "utf-8"), mtime=0)


# ---------------------------------------------------- G3 Myle (XML) / Helix (JSON lines)
def mh_trip_event(r: dict) -> str:
    key = r["rec_key"]
    if int(r["vendor_id"]) == 6:
        fare = _num(r["fare_amount"])
        xml = (
            f'<trip id={quoteattr(r["trip_uid"])} version="{int(r["version"])}" '
            f'status="{r["status"]}" updated="{iso_ny(r["updated_at"])}">'
            f'<pickup at="{iso_ny(r["pickup_datetime"])}" '
            f'zone="{_int(r["pu_location_id"])}"/>'
            f'<dropoff at="{iso_ny(r["dropoff_datetime"])}" '
            f'zone="{_int(r["do_location_id"])}"/>'
            f"<riders>{_text(_int(r['passenger_count']))}</riders>"
            f"<miles>{_fmt(r['trip_distance'])}</miles><rate>{_int(r['ratecode_id']) or ''}</rate>"
            f'<payment code="{_int(r["payment_type"])}"/>'
            f'<fare currency="USD">{"" if fare is None else f"{fare:.2f}"}</fare>'
            f"<extra>{_fmt(r['extra'])}</extra><mta>{_fmt(r['mta_tax'])}</mta>"
            f"<tip>{_fmt(r['tip_amount'])}</tip><tolls>{_fmt(r['tolls_amount'])}</tolls>"
            f"<improvement>{_fmt(r['improvement_surcharge'])}</improvement>"
            f"<congestion>{_fmt(r['congestion_surcharge'])}</congestion>"
            f"<airport>{_fmt(r['airport_fee'])}</airport>"
            f"<cbd>{_fmt(r['cbd_congestion_fee'])}</cbd>"
            f"<total>{_fmt(r['total_amount'])}</total>"
            f'<trace server="myle-edge-{int(unit(key, "srv") * 4)}" '
            f'latency_ms="{int(unit(key, "lat") * 90)}"/>'
            "</trip>"
        )
        return xml[:-12] if r.get("corrupt") else xml
    obj = {
        "tripId": r["trip_uid"],
        "rev": int(r["version"]),
        "state": r["status"],
        "updatedMs": epoch_ms(r["updated_at"]),
        "pickupMs": epoch_ms(r["pickup_datetime"]),
        "dropoffMs": epoch_ms(r["dropoff_datetime"]),
        "puZone": _int(r["pu_location_id"]),
        "doZone": _int(r["do_location_id"]),
        "pax": _messy_number(_int(r["passenger_count"]), key, "pax"),
        "miles": _num(r["trip_distance"]),
        "rateCode": _int(r["ratecode_id"]),
        "payCode": _int(r["payment_type"]),
        "amounts": {
            "fare": _num(r["fare_amount"]),
            "extra": _num(r["extra"]),
            "mta": _num(r["mta_tax"]),
            "tip": _num(r["tip_amount"]),
            "tolls": _num(r["tolls_amount"]),
            "improvement": _num(r["improvement_surcharge"]),
            "congestion": _num(r["congestion_surcharge"]),
            "airport": _num(r["airport_fee"]),
            "cbd": _num(r["cbd_congestion_fee"]),
            "total": _num(r["total_amount"]),
        },
        "traceId": f"{zlib.crc32(key.encode()):08x}",
        "sessionToken": "redacted",
    }
    text = json.dumps(obj, separators=(",", ":"))
    return text[:-7] if r.get("corrupt") else text


# ---------------------------------------------------------------- G4 TLC portal (HTML)
def money_display(v: float) -> str:
    return f"${v:,.2f}"


def compact(v: float) -> str:
    return f"{v / 1000:.1f}k" if abs(v) >= 1000 else f"{v:.0f}"


def portal_page(
    hour: datetime,
    rows: pd.DataFrame,
    recent: pd.DataFrame,
    page: int,
    pages: int,
    layout: int,
) -> str:
    """Bảng zone x giờ của giờ `hour` (trang `page`), bảng chuyến gần đây, cộng menu/quảng cáo."""
    head = (
        "<!DOCTYPE html><html><head><meta charset='utf-8'><title>NYC TLC Open Data Portal</title>"
        "<script>window.dataLayer=[];function track(e){dataLayer.push(e)}</script>"
        "<style>.ad{background:#ffe}</style></head><body>"
        "<nav class='menu'><a href='/portal/'>Home</a> | <a href='#'>Datasets</a> | "
        "<a href='#'>FAQ</a></nav><div class='ad'>Sponsored: <a href='#'>Ride with us - 20% off</a>"
        "<script>track('ad')</script></div><h1>Hourly trip summary</h1>"
        f"<p class='as-of'>Hour starting <time datetime='{hour.isoformat()}'>"
        f"{hour:%Y-%m-%d %H:00}</time> (New York)</p>"
    )
    body = []
    if layout == 1:
        body.append("<table class='summary'><thead><tr><th>Zone</th><th>Trips</th><th>Revenue</th>")
        body.append("<th>Avg fare</th><th>Avg tip</th></tr></thead><tbody>")
        for r in rows.itertuples():
            body.append(
                f"<tr><td data-zone='{r.zone}'>{r.zone}</td><td>{compact(r.trips)}</td>"
                f"<td>{money_display(r.revenue)}</td><td>{money_display(r.avg_fare)}</td>"
                f"<td>{money_display(r.avg_tip)}</td></tr>"
            )
        body.append("</tbody></table>")
    else:
        # layout mới: div thay cho table, đổi class và thứ tự cột
        body.append("<div class='stats-grid'>")
        for r in rows.itertuples():
            body.append(
                f"<div class='stat-row' data-location='{r.zone}'>"
                f"<span class='rev'>{money_display(r.revenue)}</span>"
                f"<span class='cnt'>{compact(r.trips)}</span>"
                f"<span class='fare'>{money_display(r.avg_fare)}</span>"
                f"<span class='tip'>{money_display(r.avg_tip)}</span></div>"
            )
        body.append("</div>")
    nav = " ".join(
        f"<a class='page{' current' if p == page else ''}' href='/portal/?page={p}'>{p}</a>"
        for p in range(1, pages + 1)
    )
    body.append(f"<div class='pagination'>{nav}</div><h2>Recent trips</h2><table class='recent'>")
    body.append("<tr><th>Dropoff</th><th>From</th><th>To</th><th>Total</th></tr>")
    for r in recent.itertuples():
        body.append(
            f"<tr><td>{r.dropoff_datetime:%H:%M}</td><td>{r.pu_location_id}</td>"
            f"<td>{r.do_location_id}</td><td>{money_display(r.total_amount)}</td></tr>"
        )
    body.append("</table><footer>© NYC TLC (simulated)</footer></body></html>")
    return head + "".join(body)
