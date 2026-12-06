"""Đọc dữ liệu batch và xuất các bảng phân tích."""

import json
from uuid import uuid4

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from elasticsearch import helpers

from taxi.es import client
from taxi.storage import GOLD, key, object_store


def dataset(path):
    return ds.dataset(key(path), filesystem=object_store(), format="parquet")


def save(name, frame):
    fs = object_store()
    path = key(GOLD, name)
    fs.create_dir(path)
    pq.write_table(
        pa.Table.from_pandas(frame, preserve_index=False),
        path + "/data.parquet",
        filesystem=fs,
        compression="zstd",
    )


def publish(alias, frames):
    # Chỉ chuyển alias sau khi ghi xong cả đợt.
    es = client()
    index = f"{alias}-{uuid4().hex}"
    es.indices.create(
        index=index,
        mappings={
            "properties": {
                "window_start": {"type": "date"},
                "view": {"type": "keyword"},
                "reason": {"type": "keyword"},
                "zone_id": {"type": "integer"},
            }
        },
    )
    for name, frame in frames.items():
        docs = json.loads(frame.to_json(orient="records", date_format="iso", double_precision=12))
        helpers.bulk(es, ({"_index": index, "_source": {"view": name, **doc}} for doc in docs))
    es.indices.refresh(index=index)
    es.indices.update_aliases(
        actions=[
            {"remove": {"index": "*", "alias": alias, "must_exist": False}},
            {"add": {"index": index, "alias": alias}},
        ]
    )
