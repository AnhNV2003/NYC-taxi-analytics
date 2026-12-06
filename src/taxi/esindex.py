"""Ghi lô document vào Elasticsearch theo `_id` (chạy lại thì ghi đè, không nhân bản)."""

from __future__ import annotations

from collections.abc import Iterable

from elasticsearch import Elasticsearch, helpers

from project_config import DEFAULT_ES_URL


def index_docs(
    index: str,
    docs: Iterable[dict],
    id_field: str,
    properties: dict | None = None,
    es: Elasticsearch | None = None,
) -> int:
    """Tạo index (kèm mapping) nếu chưa có rồi bulk index; trả về số document đã ghi."""
    es = es or Elasticsearch(DEFAULT_ES_URL, request_timeout=60)
    if not es.indices.exists(index=index):
        es.indices.create(
            index=index,
            settings={"number_of_shards": 1, "number_of_replicas": 0},
            mappings={"properties": properties or {}},
        )
    actions = ({"_index": index, "_id": str(d[id_field]), "_source": d} for d in docs)
    ok, _ = helpers.bulk(es, actions, refresh="wait_for")
    return ok
