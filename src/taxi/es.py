"""Tiện ích Elasticsearch dùng chung: client, index template cho speed layer / ML / crawler."""

from __future__ import annotations

import csv
from collections.abc import Iterable
from datetime import datetime
from functools import lru_cache
from zoneinfo import ZoneInfo

from elasticsearch import Elasticsearch, helpers

from project_config import DEFAULT_ES_HOSTS, DEFAULT_ES_REPLICAS, DEFAULT_ZONE_LOOKUP_PATH

NY = ZoneInfo("America/New_York")

ZONE_TIME = {
    "zone_id": {"type": "integer"},
    "borough": {"type": "keyword"},
    "zone_name": {"type": "keyword"},
    "window_start": {"type": "date"},
    "window_end": {"type": "date"},
    "grain": {"type": "keyword"},
    "layer": {"type": "keyword"},
    "pickups": {"type": "long"},
    "dropoffs": {"type": "long"},
    "revenue": {"type": "double"},
    "avg_fare": {"type": "double"},
    "avg_distance": {"type": "double"},
    "avg_duration_min": {"type": "double"},
    "event_time": {"type": "date"},
    "processed_at": {"type": "date"},
}

TEMPLATES: dict[str, dict] = {
    "realtime-zone-demand": {"patterns": ["realtime-zone-demand*"], "properties": ZONE_TIME},
    "realtime-trips": {
        "patterns": ["realtime-trips*"],
        "properties": {
            "trip_uid": {"type": "keyword"},
            "source": {"type": "keyword"},
            "record_version": {"type": "integer"},
            "record_status": {"type": "keyword"},
            "pickup_datetime": {"type": "date"},
            "dropoff_datetime": {"type": "date"},
            "pu_location_id": {"type": "integer"},
            "do_location_id": {"type": "integer"},
            "vendor_name": {"type": "keyword"},
            "payment_type_name": {"type": "keyword"},
            "trip_distance": {"type": "double"},
            "trip_duration_min": {"type": "double"},
            "fare_amount": {"type": "double"},
            "tip_amount": {"type": "double"},
            "total_amount": {"type": "double"},
            "dq_flags": {"type": "keyword"},
            "is_valid_demand": {"type": "boolean"},
            "is_valid_fare": {"type": "boolean"},
            "is_valid_duration": {"type": "boolean"},
            "processed_at": {"type": "date"},
        },
    },
    "realtime-alerts": {
        "patterns": ["realtime-alerts*"],
        "properties": {
            **ZONE_TIME,
            "expected": {"type": "double"},
            "stddev": {"type": "double"},
            "z_score": {"type": "double"},
            "direction": {"type": "keyword"},
        },
    },
    "ml": {
        "patterns": ["ml-*", "dispatch-*"],
        "properties": {
            "zone_id": {"type": "integer"},
            "borough": {"type": "keyword"},
            "zone_name": {"type": "keyword"},
            "issued_at": {"type": "date"},
            "window_start": {"type": "date"},
            "window_end": {"type": "date"},
            "horizon": {"type": "integer"},
            "predicted": {"type": "double"},
            "baseline": {"type": "double"},
            "actual": {"type": "double"},
            "abs_error": {"type": "double"},
            "rank": {"type": "integer"},
            "model_name": {"type": "keyword"},
            "model_version": {"type": "keyword"},
            "mae": {"type": "double"},
            "wape": {"type": "double"},
            "processed_at": {"type": "date"},
        },
    },
    "crawler": {
        "patterns": ["crawler-*"],
        "properties": {
            "@timestamp": {"type": "date"},
            "crawler_id": {"type": "keyword"},
            "source": {"type": "keyword"},
            "virtual_now": {"type": "date"},
            "gap_start": {"type": "date"},
            "gap_end": {"type": "date"},
            "reason": {"type": "keyword"},
        },
    },
    "dlq": {
        "patterns": ["dlq-*"],
        "properties": {
            "source": {"type": "keyword"},
            "reason": {"type": "keyword"},
            "crawled_at": {"type": "date"},
            "processed_at": {"type": "date"},
        },
    },
    "portal": {
        "patterns": ["portal-*"],
        "properties": {
            "hour": {"type": "date"},
            "zone": {"type": "integer"},
            "trips": {"type": "long"},
            "revenue": {"type": "double"},
            "layout": {"type": "integer"},
        },
    },
}


@lru_cache(maxsize=1)
def client() -> Elasticsearch:
    return Elasticsearch(DEFAULT_ES_HOSTS, request_timeout=60, retry_on_timeout=True)


def ensure_templates(es: Elasticsearch | None = None, replicas: int = DEFAULT_ES_REPLICAS) -> None:
    """Tạo/cập nhật index template (số replica theo môi trường: dev 0, cụm 1)."""
    es = es or client()
    for name, spec in TEMPLATES.items():
        es.indices.put_index_template(
            name=f"nyc-{name}",
            index_patterns=spec["patterns"],
            template={
                "settings": {"number_of_shards": 1, "number_of_replicas": replicas},
                "mappings": {"dynamic": True, "properties": spec["properties"]},
            },
            priority=100,
        )


def index_docs(
    index: str,
    docs: Iterable[dict],
    id_field: str,
    properties: dict | None = None,
    es: Elasticsearch | None = None,
) -> int:
    """Tạo index (kèm mapping) nếu chưa có rồi bulk theo `_id`: chạy lại thì ghi đè."""
    es = es or client()
    if not es.indices.exists(index=index):
        es.indices.create(
            index=index,
            settings={"number_of_shards": 1, "number_of_replicas": DEFAULT_ES_REPLICAS},
            mappings={"properties": properties or {}},
        )
    actions = ({"_index": index, "_id": str(d[id_field]), "_source": d} for d in docs)
    ok, _ = helpers.bulk(es, actions, refresh="wait_for")
    return ok


def iso_ny(ts: datetime | None) -> str | None:
    """Giờ New York (naive) -> ISO có offset, để ES lưu đúng thời điểm."""
    if ts is None:
        return None
    return ts.replace(tzinfo=NY).isoformat() if ts.tzinfo is None else ts.isoformat()


@lru_cache(maxsize=1)
def zones() -> dict[int, tuple[str, str]]:
    """LocationID -> (borough, zone)."""
    with open(DEFAULT_ZONE_LOOKUP_PATH, newline="", encoding="utf-8") as f:
        return {int(r["LocationID"]): (r["Borough"], r["Zone"]) for r in csv.DictReader(f)}
