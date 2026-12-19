"""S3: cảnh báo theo giờ đã đóng và cờ chất lượng chuyến."""

import argparse
import logging
import os
import time
from collections import defaultdict
from datetime import UTC, datetime, timedelta

import pandas as pd
import requests
from elasticsearch import helpers

from taxi.es import NY, client
from taxi.jobs.analytics_io import dataset

INDEX = "realtime-alerts"
log = logging.getLogger(__name__)
RULES = {"implausible_speed", "bad_amount", "fare_residual_outlier", "bad_duration", "bad_distance"}


def demand_alerts(demand, baseline):
    hours = defaultdict(dict)
    for doc in demand:
        hour = datetime.fromisoformat(doc["window_start"]).astimezone(UTC)
        hours[hour][doc["zone_id"]] = doc["pickups"]
    for hour, actual in hours.items():
        local = hour.astimezone(NY)
        for row in baseline.get((local.isoweekday(), local.hour), []):
            if hour < row.ref_end or row.n_hours < 2 or row.std_pickups <= 0:
                continue
            count = actual.get(row.zone_id, 0)
            z = (count - row.mean_pickups) / row.std_pickups
            if abs(z) >= 3:
                yield (
                    f"demand-{row.zone_id}-{int(hour.timestamp())}",
                    {
                        "kind": "demand",
                        "grain": "1h",
                        "zone_id": row.zone_id,
                        "zone_name": row.zone_name,
                        "borough": row.borough,
                        "window_start": local.isoformat(),
                        "window_end": (hour + timedelta(hours=1)).astimezone(NY).isoformat(),
                        "expected": row.mean_pickups,
                        "stddev": row.std_pickups,
                        "pickups": count,
                        "z_score": z,
                        "direction": "high" if z > 0 else "low",
                    },
                )


def trip_alert(doc):
    flags = sorted(RULES.intersection(doc["dq_flags"] or []))
    if doc["record_status"] == "active" and flags:
        return {
            "kind": "trip",
            "trip_uid": doc["trip_uid"],
            "rules": flags,
            "window_start": doc["pickup_datetime"],
            "zone_id": doc["pu_location_id"],
        }


def scan(es, index, field, start, end, filters=(), fields=True):
    interval = {"range": {field: {"gte": start.isoformat(), "lt": end.isoformat()}}}
    return helpers.scan(
        es,
        index=index,
        query={"query": {"bool": {"filter": [interval, *filters]}}},
        _source=fields,
        ignore_unavailable=True,
    )


def run(es, start, end):
    if start >= end or any(t.minute or t.second or t.microsecond for t in (start, end)):
        raise ValueError("Cần khoảng giờ tròn, đầu nhỏ hơn cuối")
    groups = defaultdict(list)
    try:
        base = dataset("gold/zone_hour_baseline").to_table().to_pandas()
    except FileNotFoundError:
        log.info("Chưa có baseline batch, vẫn dò cờ bất thường theo chuyến")
    else:
        base["ref_end"] = pd.to_datetime(base.ref_end, utc=True)
        for row in base.itertuples():
            groups[row.day_of_week, row.hour].append(row)
    windows = scan(
        es,
        "realtime-zone-demand",
        "window_start",
        start,
        end,
        [{"term": {"grain": "1h"}}],
        ["window_start", "zone_id", "pickups"],
    )
    docs = dict(demand_alerts((h["_source"] for h in windows), groups))
    trips = scan(
        es,
        "realtime-trips",
        "pickup_datetime",
        start,
        end,
        [{"term": {"record_status": "active"}}, {"terms": {"dq_flags": sorted(RULES)}}],
        ["trip_uid", "record_status", "pickup_datetime", "pu_location_id", "dq_flags"],
    )
    for hit in trips:
        if alert := trip_alert(hit["_source"]):
            docs["trip-" + hit["_id"]] = alert
    previous = set()
    if es.indices.exists(index=INDEX):
        previous = {
            h["_id"]
            for h in scan(es, INDEX, "window_start", start, end, fields=False)
            if h["_id"].startswith(("trip-", "demand-"))
        }
    helpers.bulk(es, ({"_index": INDEX, "_id": uid, "_source": doc} for uid, doc in docs.items()))
    # Bỏ cảnh báo cũ nếu dữ liệu đến muộn đã sửa kết quả.
    helpers.bulk(
        es,
        ({"_op_type": "delete", "_index": INDEX, "_id": uid} for uid in previous - docs.keys()),
        ignore_status=(404,),
    )
    print(
        start,
        end,
        "demand",
        sum(d["kind"] == "demand" for d in docs.values()),
        "trip",
        sum(d["kind"] == "trip" for d in docs.values()),
        flush=True,
    )


def as_utc(value):
    return (value if value.tzinfo else value.replace(tzinfo=NY)).astimezone(UTC)


def virtual_now():
    url = os.environ.get("SIM_URL", "http://localhost:8000")
    response = requests.get(f"{url.rstrip('/')}/clock", timeout=10)
    response.raise_for_status()
    return datetime.fromisoformat(response.json()["virtual_now"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=datetime.fromisoformat)
    parser.add_argument("--end", type=datetime.fromisoformat)
    parser.add_argument("--loop", action="store_true")
    args = parser.parse_args()
    es = client()
    if args.loop:
        if args.start or args.end:
            parser.error("--loop dùng giờ simulator")
        last = None
        while True:
            try:
                now = virtual_now()
            except requests.RequestException:
                # simulator chưa lên (bật cụm theo thứ tự node): chờ thay vì để container chết
                time.sleep(5)
                continue
            end = as_utc(now).replace(minute=0, second=0, microsecond=0)
            if end != last:
                run(es, min(last or end, end - timedelta(hours=3)), end)
                last = end
            time.sleep(5)
    elif args.start and args.end:
        run(es, as_utc(args.start), as_utc(args.end))
    else:
        parser.error("Cần --start và --end hoặc --loop")


if __name__ == "__main__":
    main()
