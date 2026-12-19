"""Speed layer: S2 (Kafka raw.* -> adapter -> làm sạch -> ES) và S4 (archive raw vào bronze/crawl).

S2 gồm hai streaming query đọc cùng các topic raw:

- `s2_speed` (chuyến): adapter S1 -> R1 -> làm sạch -> watermark theo event time -> khử trùng
  `(trip_uid, record_version)` trong watermark (`dropDuplicatesWithinWatermark`). Chuyến có event
  time cũ hơn watermark bị Spark bỏ (đếm trong `stream-metrics.late_dropped`): batch B1 xử lý.
  Mỗi micro-batch upsert chuyến vào ES `realtime-trips` (external version = `record_version`, giữ
  phiên bản mới nhất, bản huỷ thay bản cũ) rồi tính lại chính xác các cửa sổ bị ảnh hưởng (5 phút
  tumbling, 1 giờ tumbling, 1 giờ trượt 15 phút) từ `realtime-trips` và upsert vào
  `realtime-zone-demand` theo `grain + zone + window_start` (query ở append mode; upsert theo id).
- `s2_side`: bản ghi lỗi -> `raw.dlq` + `dlq-records`, số liệu portal -> `portal-hourly`.

Event time = `pickup_datetime`, kẹp bởi `updated_at` (mốc nguồn ghi bản ghi): một chuyến không thể
xảy ra sau lúc được công bố, nên timestamp rác ở tương lai không đẩy watermark đi quá giờ ảo.

Chạy: `python -m taxi.jobs.stream` (Spark local[*] hoặc spark://...).
"""

from __future__ import annotations

import argparse
import logging
import time
from datetime import UTC, datetime, timedelta
from typing import override

from elasticsearch import helpers
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from project_config import DEFAULT_KAFKA_BOOTSTRAP
from spark_session import build_spark_session
from taxi import es as esu
from taxi.adapters.spark import dlq_of, parse_values, portal_of, trips_of
from taxi.cleaning import clean_trips, load_rules
from taxi.columns import UNKNOWN_ZONES
from taxi.schema import add_derived
from taxi.storage import BRONZE_CRAWL, CHECKPOINTS, s3a

log = logging.getLogger("stream")

TOPIC_SOURCE = {
    "raw.curb.api": "curb",
    "raw.cmt.files": "cmt",
    "raw.mh.push": "mh",
    "raw.portal.html": "portal",
}
DLQ_TOPIC = "raw.dlq"
TRIPS_INDEX = "realtime-trips"
DEMAND_INDEX = "realtime-zone-demand"
METRICS_INDEX = "stream-metrics"
DLQ_INDEX = "dlq-records"
PORTAL_INDEX = "portal-hourly"
# grain -> (độ dài cửa sổ, bước trượt); mọi cửa sổ ghép từ ô 5 phút
GRAINS = {
    "5m": (timedelta(minutes=5), timedelta(minutes=5)),
    "1h": (timedelta(hours=1), timedelta(hours=1)),
    "1h_slide15m": (timedelta(hours=1), timedelta(minutes=15)),
}
BUCKET = timedelta(minutes=5)
# = chu kỳ batch recompute (1 ngày ảo): phần speed bỏ qua thì batch kế tiếp tính lại
DEFAULT_WATERMARK = "24 hours"
TRIP_FIELDS = [
    "trip_uid",
    "source",
    "record_version",
    "record_status",
    "pickup_datetime",
    "dropoff_datetime",
    "pu_location_id",
    "do_location_id",
    "vendor_name",
    "payment_type_name",
    "trip_distance",
    "trip_duration_min",
    "fare_amount",
    "tip_amount",
    "total_amount",
    "dq_flags",
    "is_valid_demand",
    "is_valid_fare",
    "is_valid_duration",
    "ingested_at",
]


class Names:
    """Tên topic, index ES, checkpoint; `prefix` để chạy bản thử không đụng hệ thống đang chạy."""

    def __init__(self, prefix: str = ""):
        self.prefix = prefix
        self.topic_source = {prefix + t: s for t, s in TOPIC_SOURCE.items()}
        self.dlq_topic = prefix + DLQ_TOPIC
        self.trips = prefix + TRIPS_INDEX
        self.demand = prefix + DEMAND_INDEX
        self.metrics = prefix + METRICS_INDEX
        self.dlq = prefix + DLQ_INDEX
        self.portal = prefix + PORTAL_INDEX

    def checkpoint(self, query: str) -> str:
        return s3a(CHECKPOINTS, self.prefix + query)


def floor_window(ts: datetime, size: timedelta) -> datetime:
    """Đầu cửa sổ tumbling chứa `ts` (giờ New York naive)."""
    base = datetime(ts.year, ts.month, ts.day)
    step = int((ts - base) / size)
    return base + step * size


def window_starts(ts: datetime, size: timedelta, slide: timedelta) -> list[datetime]:
    """Đầu mọi cửa sổ (dài `size`, trượt `slide`) chứa `ts`."""
    first = floor_window(ts, slide)
    return [first - k * slide for k in range(size // slide)]


def trip_doc(row: dict, now: str) -> dict:
    doc = {k: row[k] for k in TRIP_FIELDS}
    for k in ("pickup_datetime", "dropoff_datetime", "ingested_at"):
        doc[k] = esu.iso_ny(doc[k])
    doc["processed_at"] = now
    return doc


def affected_windows(rows: list[dict]) -> dict[str, set[tuple[int, datetime]]]:
    """(zone, đầu cửa sổ) bị ảnh hưởng theo đón và theo trả, cho từng grain (bỏ zone 264/265)."""
    out: dict[str, set] = {g: set() for g in GRAINS}
    for r in rows:
        for time_field, zone_field in (
            ("pickup_datetime", "pu_location_id"),
            ("dropoff_datetime", "do_location_id"),
        ):
            if r[time_field] and r[zone_field] and r[zone_field] not in UNKNOWN_ZONES:
                for grain, (size, slide) in GRAINS.items():
                    for ws in window_starts(r[time_field], size, slide):
                        out[grain].add((r[zone_field], ws))
    return out


def _composite(es, index: str, time_field: str, zone_field: str, start, end, metrics: bool):
    """Ô (zone, 5 phút) trong [start, end) từ `realtime-trips`: số chuyến và tổng để cộng dồn."""
    query = {
        "bool": {
            "filter": [
                {"term": {"record_status": "active"}},
                {"range": {time_field: {"gte": esu.iso_ny(start), "lt": esu.iso_ny(end)}}},
            ]
        }
    }
    sub = {
        "demand_ok": {
            "filter": {"term": {"is_valid_demand": True}},
            "aggs": {"latest": {"max": {"field": time_field}}},
        }
    }
    if metrics:
        sub["fare_ok"] = {
            "filter": {"term": {"is_valid_fare": True}},
            "aggs": {
                "revenue": {"sum": {"field": "total_amount"}},
                "fare_sum": {"sum": {"field": "fare_amount"}},
                "fare_n": {"value_count": {"field": "fare_amount"}},
            },
        }
        sub["dur_ok"] = {
            "filter": {"term": {"is_valid_duration": True}},
            "aggs": {
                "dist_sum": {"sum": {"field": "trip_distance"}},
                "dist_n": {"value_count": {"field": "trip_distance"}},
                "dur_sum": {"sum": {"field": "trip_duration_min"}},
                "dur_n": {"value_count": {"field": "trip_duration_min"}},
            },
        }
    sources = [
        {"zone": {"terms": {"field": zone_field}}},
        {
            "w": {
                "date_histogram": {
                    "field": time_field,
                    "fixed_interval": "5m",
                    "time_zone": "America/New_York",
                }
            }
        },
    ]
    after = None
    while True:
        comp = {"size": 2000, "sources": sources}
        if after:
            comp["after"] = after
        res = es.search(
            index=index, size=0, query=query, aggs={"c": {"composite": comp, "aggs": sub}}
        )
        agg = res["aggregations"]["c"]
        for b in agg["buckets"]:
            ws = datetime.fromtimestamp(b["key"]["w"] / 1000, esu.NY).replace(tzinfo=None)
            yield (b["key"]["zone"], ws), bucket_stats(b)
        after = agg.get("after_key")
        if not after or not agg["buckets"]:
            break


def bucket_stats(bucket: dict) -> dict:
    """Bucket composite -> số chuyến, tổng và số giá trị (cộng được giữa các ô)."""
    out = {
        "n": bucket["demand_ok"]["doc_count"],
        "latest": bucket["demand_ok"]["latest"]["value"],
    }
    for group in ("fare_ok", "dur_ok"):
        for name, agg in bucket.get(group, {}).items():
            if isinstance(agg, dict):
                out[name] = agg["value"] or 0
    return out


def window_stats(cells: dict, zone: int, start: datetime, size: timedelta) -> dict:
    """Cộng các ô 5 phút của zone trong [start, start + size)."""
    out: dict = {"n": 0, "latest": None}
    t = start
    while t < start + size:
        for name, value in cells.get((zone, t), {}).items():
            if name == "latest":
                if value is not None and (out["latest"] is None or value > out["latest"]):
                    out["latest"] = value
            else:
                out[name] = out.get(name, 0) + value
        t += BUCKET
    return out


def _avg(stats: dict, total: str, count: str, digits: int) -> float | None:
    n = stats.get(count, 0)
    return round(stats[total] / n, digits) if n else None


def demand_doc(grain: str, zone: int, ws: datetime, pick: dict, drop: dict, now: str, zones: dict):
    size = GRAINS[grain][0]
    borough, name = zones.get(zone, ("Unknown", "Unknown"))
    latest = [v for v in (pick["latest"], drop["latest"]) if v is not None]
    event_time = datetime.fromtimestamp(max(latest) / 1000, UTC) if latest else None
    return {
        "_id": f"{grain}-{zone}-{ws:%Y%m%d%H%M}",
        "zone_id": zone,
        "borough": borough,
        "zone_name": name,
        "window_start": esu.iso_ny(ws),
        "window_end": esu.iso_ny(ws + size),
        "grain": grain,
        "layer": "realtime",
        "pickups": pick["n"],
        "dropoffs": drop["n"],
        "revenue": round(pick.get("revenue", 0.0), 2),
        "avg_fare": _avg(pick, "fare_sum", "fare_n", 2),
        "avg_distance": _avg(pick, "dist_sum", "dist_n", 3),
        "avg_duration_min": _avg(pick, "dur_sum", "dur_n", 2),
        "event_time": event_time.isoformat() if event_time else None,
        "processed_at": now,
    }


def demand_docs(es, names: Names, windows: dict[str, set], now: str, zones: dict) -> list[dict]:
    """Tính lại các cửa sổ bị ảnh hưởng từ ô 5 phút (2 truy vấn cho mọi grain)."""
    spans = [(ws, ws + GRAINS[g][0]) for g, pairs in windows.items() for _, ws in pairs]
    if not spans:
        return []
    start, end = min(s for s, _ in spans), max(e for _, e in spans)
    trips = names.trips
    pick = dict(_composite(es, trips, "pickup_datetime", "pu_location_id", start, end, True))
    drop = dict(_composite(es, trips, "dropoff_datetime", "do_location_id", start, end, False))
    docs = []
    for grain, pairs in windows.items():
        size = GRAINS[grain][0]
        for zone, ws in pairs:
            p, d = window_stats(pick, zone, ws, size), window_stats(drop, zone, ws, size)
            docs.append({"_index": names.demand, **demand_doc(grain, zone, ws, p, d, now, zones)})
    return docs


def trip_stream(raw: DataFrame, rules, watermark: str) -> DataFrame:
    """Chuyến đã làm sạch (bỏ dòng quarantine), có watermark và khử trùng trong watermark."""
    trips = clean_trips(add_derived(trips_of(parse_values(raw))), rules)
    return (
        trips.where(F.col("quarantine_reason").isNull())
        .withColumn("event_time", F.least("pickup_datetime", "updated_at"))
        .withWatermark("event_time", watermark)
        .dropDuplicatesWithinWatermark(["trip_uid", "record_version"])
    )


def make_trip_handler(names: Names):
    es = esu.client()
    zone_map = esu.zones()

    def handle(batch: DataFrame, batch_id: int) -> None:
        t0 = time.time()
        now = datetime.now(UTC).isoformat()
        rows = [r.asDict() for r in batch.select(*TRIP_FIELDS).collect()]
        if rows:
            actions = (
                {
                    "_index": names.trips,
                    "_id": r["trip_uid"],
                    "version": r["record_version"],
                    "version_type": "external_gte",
                    "_source": trip_doc(r, now),
                }
                for r in rows
            )
            helpers.bulk(es, actions, chunk_size=2000, ignore_status=(409,))
            es.indices.refresh(index=names.trips)
            docs = demand_docs(es, names, affected_windows(rows), now, zone_map)
            helpers.bulk(es, docs, chunk_size=2000)
        lag = None
        ingested = [r["ingested_at"] for r in rows if r["ingested_at"]]
        if ingested:
            newest = max(ingested).replace(tzinfo=esu.NY)
            lag = (datetime.now(UTC) - newest).total_seconds()
        metric = {
            "@timestamp": now,
            "query": "s2_speed",
            "batch_id": batch_id,
            "trips": len(rows),
            "duration_s": round(time.time() - t0, 2),
            "lag_s": lag,
        }
        es.update(index=names.metrics, id=f"s2_speed-{batch_id}", doc=metric, doc_as_upsert=True)
        log.info("batch %s: %d trips, %.1fs", batch_id, len(rows), time.time() - t0)

    return handle


def make_side_handler(rules, names: Names):
    es = esu.client()

    def handle(batch: DataFrame, batch_id: int) -> None:
        now = datetime.now(UTC).isoformat()
        parsed = parse_values(batch.selectExpr("CAST(value AS STRING) AS value")).persist()
        trips = clean_trips(add_derived(trips_of(parsed)), rules)
        rejected = trips.where("quarantine_reason IS NOT NULL").select(
            "source", F.col("quarantine_reason").alias("reason"), "trip_uid"
        )
        dlq = dlq_of(parsed)
        bad = dlq.count() + rejected.count()
        if bad:
            out = dlq.select(F.to_json(F.struct("*")).alias("value")).unionByName(
                rejected.select(F.to_json(F.struct("*")).alias("value"))
            )
            out.write.format("kafka").option(
                "kafka.bootstrap.servers", DEFAULT_KAFKA_BOOTSTRAP
            ).option("topic", names.dlq_topic).save()
            dlq_docs = [
                {"_index": names.dlq, **r.asDict(), "processed_at": now}
                for r in dlq.select("source", "reason", "detail", "crawled_at").collect()
            ]
            helpers.bulk(es, dlq_docs, raise_on_error=False)
        portal = [
            {
                "_index": names.portal,
                "_id": f"{r['hour']:%Y%m%d%H}-{r['zone']}",
                **{k: r[k] for k in ("zone", "trips", "revenue", "avg_fare", "avg_tip", "layout")},
                "hour": esu.iso_ny(r["hour"]),
                "processed_at": now,
            }
            for r in (x.asDict() for x in portal_of(parsed).collect())
        ]
        if portal:
            helpers.bulk(es, portal)
        parsed.unpersist()
        metric = {"@timestamp": now, "query": "s2_side", "dlq": bad, "portal_rows": len(portal)}
        es.index(index=names.metrics, id=f"s2_side-{batch_id}", document=metric)
        log.info("side %s: %d dlq, %d portal", batch_id, bad, len(portal))

    return handle


class WatermarkMetrics(StreamingQueryListener):
    """Ghi watermark và số chuyến bị bỏ vì đến muộn của mỗi micro-batch `s2_speed`."""

    def __init__(self, names: Names):
        self.names = names

    @override
    def onQueryStarted(self, event) -> None:
        pass

    @override
    def onQueryProgress(self, event) -> None:
        progress = event.progress
        if progress.name != "s2_speed":
            return
        state = progress.stateOperators[0] if progress.stateOperators else None
        doc = {
            "batch_id": progress.batchId,
            "watermark": progress.eventTime.get("watermark"),
            "max_event_time": progress.eventTime.get("max"),
            "input_rows": progress.numInputRows,
            "late_dropped": state.numRowsDroppedByWatermark if state else 0,
            "dedupe_state_rows": state.numRowsTotal if state else 0,
        }
        esu.client().update(
            index=self.names.metrics,
            id=f"s2_speed-{progress.batchId}",
            doc={k: v for k, v in doc.items() if v is not None},
            doc_as_upsert=True,
        )

    @override
    def onQueryIdle(self, event) -> None:
        pass

    @override
    def onQueryTerminated(self, event) -> None:
        pass


def ensure_indices(es, names: Names) -> None:
    """Tên mặc định: cập nhật template. Bản thử (prefix): tạo index cùng mapping, giữ template."""
    if not names.prefix:
        esu.ensure_templates(es)
        return
    for base, index in ((TRIPS_INDEX, names.trips), (DEMAND_INDEX, names.demand)):
        if not es.indices.exists(index=index):
            es.indices.create(
                index=index,
                settings={"number_of_shards": 1, "number_of_replicas": 0},
                mappings={"properties": esu.TEMPLATES[base]["properties"]},
            )


def kafka_stream(spark, names: Names, max_offsets: int) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", DEFAULT_KAFKA_BOOTSTRAP)
        .option("subscribe", ",".join(names.topic_source))
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", max_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )


def start_archive(spark, names: Names, trigger: str):
    """S4: envelope nguyên bản -> bronze/crawl/source=<nguồn>/ingest_date=<ngày>/ (chỉ ghi thêm)."""
    mapping = F.create_map(*[F.lit(x) for kv in names.topic_source.items() for x in kv])
    raw = kafka_stream(spark, names, 5000).select(
        mapping[F.col("topic")].alias("source"),
        F.to_date("timestamp").alias("ingest_date"),
        "topic",
        "partition",
        "offset",
        F.col("timestamp").alias("kafka_ts"),
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
    )
    return (
        raw.writeStream.format("parquet")
        .option("path", s3a(BRONZE_CRAWL))
        .option("checkpointLocation", names.checkpoint("s4_archive"))
        .partitionBy("source", "ingest_date")
        .trigger(processingTime=trigger)
        .queryName("s4_archive")
        .start()
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trigger", default="10 seconds")
    parser.add_argument("--archive-trigger", default="1 minute")
    # mỗi message là 1 trang tới 500 chuyến: 100 message/micro-batch giữ RAM driver ổn định
    parser.add_argument("--max-offsets", type=int, default=100)
    parser.add_argument("--watermark", default=DEFAULT_WATERMARK, help="độ trễ tối đa (event time)")
    parser.add_argument("--prefix", default="", help="tiền tố topic/index/checkpoint (bản thử)")
    parser.add_argument("--no-archive", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    logging.getLogger("elastic_transport").setLevel(logging.WARNING)
    logging.getLogger("py4j").setLevel(logging.WARNING)

    names = Names(args.prefix)
    ensure_indices(esu.client(), names)
    spark = build_spark_session("speed-layer", extra_configs={"spark.sql.shuffle.partitions": "8"})
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(WatermarkMetrics(names))
    rules = load_rules()
    speed = (
        trip_stream(kafka_stream(spark, names, args.max_offsets), rules, args.watermark)
        .writeStream.foreachBatch(make_trip_handler(names))
        .outputMode("append")
        .option("checkpointLocation", names.checkpoint("s2_speed_wm"))
        .trigger(processingTime=args.trigger)
        .queryName("s2_speed")
        .start()
    )
    (
        kafka_stream(spark, names, args.max_offsets)
        .writeStream.foreachBatch(make_side_handler(rules, names))
        .option("checkpointLocation", names.checkpoint("s2_side"))
        .trigger(processingTime=args.trigger)
        .queryName("s2_side")
        .start()
    )
    if not args.no_archive:
        start_archive(spark, names, args.archive_trigger)
    speed.awaitTermination()


if __name__ == "__main__":
    main()
