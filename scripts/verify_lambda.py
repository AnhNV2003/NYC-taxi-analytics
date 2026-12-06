"""Kiểm tra alias, API và số chuyến quanh cutoff của Lambda đang chạy."""

import argparse
import os
from datetime import datetime, timedelta

import requests

from serving.handoff import STATE_INDEX
from taxi.es import client


def totals(es, index, start, end, zone):
    filters = [
        {"term": {"grain": "1h"}},
        {"range": {"window_start": {"gte": start.isoformat(), "lt": end.isoformat()}}},
    ]
    if zone is not None:
        filters.append({"term": {"zone_id": zone}})
    response = es.search(
        index=index,
        size=0,
        query={"bool": {"filter": filters}},
        aggs={
            "hours": {
                "date_histogram": {
                    "field": "window_start",
                    "fixed_interval": "1h",
                    "min_doc_count": 1,
                },
                "aggs": {"pickups": {"sum": {"field": "pickups"}}},
            }
        },
    )
    return {
        int(row["key"]): int(row["pickups"]["value"])
        for row in response["aggregations"]["hours"]["buckets"]
    }


def verify(es, api, hours, zone):
    alias = "zone-demand"
    state = es.get(index=STATE_INDEX, id=alias)["_source"]
    batch, live = state["batch_index"], state["realtime_index"]
    cutoff = datetime.fromisoformat(state["batch_cutoff"])
    before, after = cutoff - timedelta(hours=hours), cutoff + timedelta(hours=hours)
    mounts = es.indices.get_alias(name=alias).body
    assert set(mounts) == {batch, live}, mounts.keys()
    for index, condition in [(batch, "lt"), (live, "gte")]:
        actual = mounts[index]["aliases"][alias]["filter"]["range"]["window_start"]
        assert set(actual) == {condition} and datetime.fromisoformat(actual[condition]) == cutoff
    batch_hours = totals(es, batch, before, cutoff, zone)
    live_hours = totals(es, live, cutoff, after, zone)
    assert batch_hours and live_hours, "Cần chọn cutoff có dữ liệu thật ở hai phía"
    assert totals(es, alias, before, after, zone) == (batch_hours | live_hours)

    query = {"from": before.isoformat(), "to": after.isoformat(), "limit": 10000}
    if zone is not None:
        query["zone"] = zone
    response = requests.get(api + "/demand", params=query, timeout=30)
    response.raise_for_status()
    rows = response.json()["rows"]
    api_hours, seen = {}, set()
    for row in rows:
        window = datetime.fromisoformat(row["window_start"])
        key = int(window.timestamp() * 1000)
        pair = key, row["zone_id"]
        assert pair not in seen, (row["zone_id"], window)
        seen.add(pair)
        assert row["served_from"] == ("batch" if window < cutoff else "realtime")
        api_hours[key] = api_hours.get(key, 0) + row["pickups"]
    assert api_hours == (batch_hours | live_hours), (api_hours, batch_hours, live_hours)
    where = f"zone {zone}" if zone is not None else "toàn bộ zone"
    print(f"Alias/API khớp {len(rows):,} ô zone–giờ của {where} tại cutoff {cutoff.isoformat()}.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", default=os.environ.get("QUERY_API_URL", "http://localhost:8001"))
    parser.add_argument("--hours", type=int, default=3)
    parser.add_argument("--zone", type=int)
    args = parser.parse_args()
    maximum = 24 if args.zone is not None else 18
    if not 1 <= args.hours <= maximum:
        parser.error(f"--hours phải nằm trong khoảng 1 đến {maximum}")
    verify(client(), args.api.rstrip("/"), args.hours, args.zone)


if __name__ == "__main__":
    main()
