"""B4 + O3: đẩy gold views lên Elasticsearch, đổi alias nguyên khối.

Mỗi view: ghi vào index mới `batch-<view>-r<run_id>` (mapping cố định, `dynamic: strict`) → kiểm
số document = số dòng gold → một lệnh `_aliases` chuyển alias `batch-<view>` sang index mới → giữ 2
phiên bản gần nhất. Mỗi lần chạy ghi một document vào `batch-runs`.
"""

from __future__ import annotations

import argparse
import re
import sys
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from elasticsearch import Elasticsearch, NotFoundError, helpers
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from project_config import DEFAULT_ES_HOSTS, DEFAULT_ES_REPLICAS
from spark_session import build_spark_session
from taxi.jobs.b3_gold import parse_cutoff, read_gold_manifest, ts
from taxi.jobs.common import JOB_CONFIGS
from taxi.storage import GOLD, s3a

LAYER = "batch"
RUNS_INDEX = "batch-runs"
KEEP_VERSIONS = 2
# ISO-8601 kèm offset theo session timezone (America/New_York), ví dụ 2023-08-01T00:00:00-04:00
ISO_FORMAT = "yyyy-MM-dd'T'HH:mm:ssXXX"


@dataclass(frozen=True)
class ViewSpec:
    name: str
    key: tuple[str, ...]  # cột tạo _id (rerun idempotent)
    time_field: str | None = None  # cột lọc theo --since
    grain: str | None = None  # "1h" / "1d" cho view zone × thời gian
    large: bool = False  # chỉ đẩy phần từ --since

    @property
    def alias(self) -> str:
        return f"batch-{self.name}"


VIEWS = {
    v.name: v
    for v in [
        ViewSpec("zone_hourly_demand", ("zone_id", "window_start"), "window_start", "1h", True),
        ViewSpec("od_daily", ("date", "pu_zone_id", "do_zone_id"), "date", "1d", True),
        ViewSpec("daily_kpi", ("date",), "date", "1d"),
        ViewSpec("monthly_trend", ("month",), "month"),
        ViewSpec("dq_monthly", ("month", "source", "flag"), "month"),
        ViewSpec("zone_hour_baseline", ("zone_id", "day_of_week", "hour")),
        ViewSpec("zone_profile_168h", ("zone_id", "day_of_week", "hour")),
        ViewSpec("zone_net_flow", ("zone_id", "hour", "day_type")),
        ViewSpec("earnings_zone_hour", ("zone_id", "hour", "day_type")),
    ]
}

META_MAPPING = {
    "layer": {"type": "keyword"},
    "run_id": {"type": "keyword"},
    "batch_cutoff": {"type": "date"},
    "grain": {"type": "keyword"},
}
_ES_TYPES = {
    T.IntegerType: "integer",
    T.LongType: "long",
    T.DoubleType: "double",
    T.StringType: "keyword",
    T.BooleanType: "boolean",
    T.TimestampType: "date",
    T.DateType: "date",
}


# ---- Hàm thuần (test không cần ES) ----


def index_name(view: str, run_id: str) -> str:
    """Tên index hợp lệ cho ES (chữ thường, bỏ ký tự cấm như `:` `+` trong run_id của Airflow)."""
    safe = re.sub(r"[^a-z0-9_.-]+", "-", run_id.lower()).strip("-_.")
    return f"batch-{view}-r{safe}"


def es_mapping(schema: T.StructType) -> dict:
    """Mapping cố định từ schema của frame đã chuẩn bị (to_es_frame) + trường meta."""
    props = {}
    for field in schema.fields:
        es_type = _ES_TYPES.get(type(field.dataType))
        if es_type is None:
            raise TypeError(f"Không map được kiểu {field.dataType} của {field.name}")
        props[field.name] = {"type": es_type}
    return {"dynamic": "strict", "properties": {**props, **META_MAPPING}}


def build_action(spec: ViewSpec, row: dict, index: str, meta: dict) -> dict:
    """Một action bulk: `_id` ghép từ khoá của view."""
    doc_id = "|".join(str(row[k]) for k in spec.key)
    source = {k: v for k, v in row.items() if v is not None}
    return {"_index": index, "_id": doc_id, "_source": {**source, **meta}}


def doc_meta(spec: ViewSpec, run_id: str, batch_cutoff: str) -> dict:
    meta = {"layer": LAYER, "run_id": run_id, "batch_cutoff": batch_cutoff}
    if spec.grain:
        meta["grain"] = spec.grain
    return meta


def alias_actions(alias: str, new_index: str, current: list[str]) -> list[dict]:
    """Các action cho MỘT lệnh `_aliases`: gỡ alias khỏi index cũ, gắn vào index mới."""
    actions = [{"remove": {"index": i, "alias": alias}} for i in sorted(current) if i != new_index]
    return [*actions, {"add": {"index": new_index, "alias": alias}}]


def stale_indices(created: dict[str, int], keep: int, protect: set[str]) -> list[str]:
    """Index cần xoá: ngoài `keep` bản mới nhất (creation_date), trừ các index trong `protect`."""
    newest = sorted(created, key=lambda i: created[i], reverse=True)
    return [i for i in newest[keep:] if i not in protect]


# ---- Spark ----


def to_es_frame(spec: ViewSpec, df: DataFrame) -> DataFrame:
    """Đổi timestamp sang ISO-8601 kèm offset New York, date sang yyyy-MM-dd; view 1 ngày có
    thêm `window_start/window_end`."""
    if spec.grain == "1d" and "window_start" not in df.columns:
        start = F.col(spec.time_field).cast("timestamp")
        df = df.withColumn("window_start", start).withColumn(
            "window_end", start + F.expr("INTERVAL 1 DAY")
        )
    cols = []
    for field in df.schema.fields:
        col = F.col(field.name)
        if isinstance(field.dataType, T.TimestampType):
            col = F.date_format(col, ISO_FORMAT)
        elif isinstance(field.dataType, T.DateType):
            col = F.date_format(col, "yyyy-MM-dd")
        cols.append(col.alias(field.name))
    return df.select(*cols)


def es_schema(spec: ViewSpec, df: DataFrame) -> T.StructType:
    """Schema để tạo mapping: như frame gốc, cột thời gian giữ kiểu date."""
    if spec.grain == "1d" and "window_start" not in df.columns:
        df = df.withColumn("window_start", F.lit(None).cast("timestamp")).withColumn(
            "window_end", F.lit(None).cast("timestamp")
        )
    return df.schema


def bulk_partition(es_hosts: list[str], spec: ViewSpec, index: str, meta: dict):
    def run(rows) -> None:
        client = Elasticsearch(es_hosts, request_timeout=120, retry_on_timeout=True)
        actions = (build_action(spec, row.asDict(), index, meta) for row in rows)
        for ok, item in helpers.streaming_bulk(
            client, actions, chunk_size=5000, max_retries=5, initial_backoff=2
        ):
            if not ok:
                raise RuntimeError(f"bulk lỗi: {item}")
        client.close()

    return run


# ---- Elasticsearch ----


def alias_targets(es: Elasticsearch, alias: str) -> list[str]:
    try:
        return list(es.indices.get_alias(name=alias).keys())
    except NotFoundError:
        return []


def creation_dates(es: Elasticsearch, pattern: str) -> dict[str, int]:
    settings = es.indices.get_settings(index=pattern, name="index.creation_date")
    return {i: int(s["settings"]["index"]["creation_date"]) for i, s in settings.items()}


def publish_view(
    es: Elasticsearch,
    spark: SparkSession,
    spec: ViewSpec,
    run_id: str,
    batch_cutoff: str,
    since: datetime | None,
    writers: int,
) -> dict:
    started = time.monotonic()
    df = spark.read.parquet(s3a(GOLD, spec.name))
    if since and spec.large:
        df = df.where(F.col(spec.time_field).cast("timestamp") >= ts(since))
    rows = df.count()
    index = index_name(spec.name, run_id)
    current = alias_targets(es, spec.alias)
    if es.indices.exists(index=index):
        if index in current:
            raise RuntimeError(f"{index} đang được phục vụ qua {spec.alias}; dùng run_id mới")
        es.indices.delete(index=index)
    es.indices.create(
        index=index,
        mappings=es_mapping(es_schema(spec, df)),
        settings={"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "-1"},
    )
    meta = doc_meta(spec, run_id, batch_cutoff)
    to_es_frame(spec, df).coalesce(writers).foreachPartition(
        bulk_partition(DEFAULT_ES_HOSTS, spec, index, meta)
    )
    es.indices.put_settings(
        index=index,
        settings={"refresh_interval": "1s", "number_of_replicas": DEFAULT_ES_REPLICAS},
    )
    es.indices.refresh(index=index)
    docs = es.count(index=index)["count"]
    if docs != rows:
        raise RuntimeError(f"{index}: {docs:,} document != {rows:,} dòng gold; giữ alias cũ")
    es.indices.update_aliases(actions=alias_actions(spec.alias, index, current))
    stale = stale_indices(creation_dates(es, f"{spec.alias}-r*"), KEEP_VERSIONS, {index})
    if stale:
        es.indices.delete(index=",".join(stale))
    return {
        "view": spec.name,
        "index": index,
        "rows_gold": rows,
        "docs": docs,
        "since": since.isoformat() if since and spec.large else None,
        "deleted": stale,
        "duration_s": round(time.monotonic() - started, 1),
    }


def ensure_runs_index(es: Elasticsearch) -> None:
    if es.indices.exists(index=RUNS_INDEX):
        return
    es.indices.create(
        index=RUNS_INDEX,
        mappings={
            "properties": {
                "run_id": {"type": "keyword"},
                "batch_cutoff": {"type": "date"},
                "status": {"type": "keyword"},
                "started_at": {"type": "date"},
                "finished_at": {"type": "date"},
                "error": {"type": "text"},
                "step_durations_s": {"type": "object"},
                "rows": {"type": "object"},
                "views": {
                    "properties": {
                        "view": {"type": "keyword"},
                        "index": {"type": "keyword"},
                        "rows_gold": {"type": "long"},
                        "docs": {"type": "long"},
                        "duration_s": {"type": "double"},
                    }
                },
            }
        },
        settings={"number_of_shards": 1, "number_of_replicas": DEFAULT_ES_REPLICAS},
    )


def resolve_since(arg: str, cutoff_iso: str) -> datetime | None:
    """`auto` = 12 tháng trước cutoff, `all` = không lọc, hoặc ngày YYYY-MM-DD."""
    if arg == "all":
        return None
    if arg == "auto":
        return parse_cutoff(cutoff_iso) - timedelta(days=365)
    return datetime.fromisoformat(arg)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--run-id", default=None, help="Mặc định lấy run_id của gold/_manifest.json"
    )
    parser.add_argument(
        "--since",
        default="auto",
        help="View lớn (zone_hourly_demand, od_daily) chỉ đẩy từ ngày này: auto (12 tháng trước"
        " cutoff) | all | YYYY-MM-DD",
    )
    parser.add_argument("--views", nargs="*", choices=sorted(VIEWS), help="Mặc định: tất cả")
    parser.add_argument("--writers", type=int, default=4, help="Số luồng bulk song song")
    args = parser.parse_args()

    manifest = read_gold_manifest()
    run_id = args.run_id or manifest["run_id"]
    cutoff = manifest["batch_cutoff"]
    since = resolve_since(args.since, cutoff)
    es = Elasticsearch(DEFAULT_ES_HOSTS, request_timeout=120, retry_on_timeout=True)
    ensure_runs_index(es)
    started_at = datetime.now(UTC)
    run_doc = {
        "run_id": run_id,
        "batch_cutoff": cutoff,
        "started_at": manifest.get("started_at", started_at.isoformat()),
        "rows": manifest.get("rows", {}),
        "step_durations_s": {"b3": round(sum(manifest.get("durations_s", {}).values()), 1)},
        "views": [],
    }
    spark = build_spark_session("b4-publish", extra_configs=JOB_CONFIGS)
    try:
        for name in args.views or VIEWS:
            result = publish_view(es, spark, VIEWS[name], run_id, cutoff, since, args.writers)
            run_doc["views"].append(result)
            print(f"{name}: {result['docs']:,} docs -> {result['index']} ({result['duration_s']}s)")
        run_doc["status"] = "success"
    except Exception as exc:
        run_doc.update(status="failed", error=str(exc)[:2000])
        raise
    finally:
        spark.stop()
        finished = datetime.now(UTC)
        run_doc["finished_at"] = finished.isoformat(timespec="seconds")
        run_doc["step_durations_s"]["b4"] = round((finished - started_at).total_seconds(), 1)
        es.index(index=RUNS_INDEX, id=run_id, document=run_doc, refresh=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
