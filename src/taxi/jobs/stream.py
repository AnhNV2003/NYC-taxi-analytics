"""Speed layer: S2 (Kafka raw.* -> adapter -> làm sạch -> ES) và S4 (archive raw vào bronze/crawl).

Mỗi micro-batch:
1. Adapter S1 tách chuyến / bản ghi lỗi / số liệu portal.
2. Chuyến đã làm sạch upsert vào ES `realtime-trips` với external version = `record_version`
   -> ES tự khử trùng và giữ phiên bản mới nhất (bản sửa, bản huỷ, bản lặp đều đúng).
3. Tính lại chính xác các cửa sổ (zone x 5 phút, zone x 1 giờ) bị ảnh hưởng từ `realtime-trips`
   rồi upsert vào `realtime-zone-demand`: dữ liệu đến muộn cũng được cập nhật vào đúng cửa sổ.

Chạy: `python -m taxi.jobs.stream` (Spark local[*] hoặc spark://...).
"""

from __future__ import annotations

import argparse
import logging
import time
from datetime import UTC, datetime, timedelta

from elasticsearch import helpers
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from project_config import DEFAULT_KAFKA_BOOTSTRAP
from spark_session import build_spark_session
from taxi import es as esu
from taxi.adapters.spark import dlq_of, parse_values, portal_of, trips_of
from taxi.cleaning import clean_trips, load_rules
from taxi.schema import add_derived
from taxi.storage import BRONZE_CRAWL, CHECKPOINTS, s3a

log = logging.getLogger("stream")

RAW_TOPICS = "raw.curb.api,raw.cmt.files,raw.mh.push,raw.portal.html"
TOPIC_SOURCE = {
    "raw.curb.api": "curb",
    "raw.cmt.files": "cmt",
    "raw.mh.push": "mh",
    "raw.portal.html": "portal",
}
TRIPS_INDEX = "realtime-trips"
DEMAND_INDEX = "realtime-zone-demand"
GRAINS = {"5m": timedelta(minutes=5), "1h": timedelta(hours=1)}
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


def floor_window(ts: datetime, size: timedelta) -> datetime:
    """Đầu cửa sổ tumbling chứa `ts` (giờ New York naive)."""
    base = datetime(ts.year, ts.month, ts.day)
    step = int((ts - base) / size)
    return base + step * size


def trip_doc(row: dict, now: str) -> dict:
    doc = {k: row[k] for k in TRIP_FIELDS}
    for k in ("pickup_datetime", "dropoff_datetime", "ingested_at"):
        doc[k] = esu.iso_ny(doc[k])
    doc["processed_at"] = now
    return doc


def affected_windows(rows: list[dict]) -> dict[str, set[tuple[int, datetime]]]:
    """(zone, đầu cửa sổ) bị ảnh hưởng theo đón và theo trả, cho từng độ mịn."""
    out: dict[str, set] = {g: set() for g in GRAINS}
    for r in rows:
        for grain, size in GRAINS.items():
            if r["pickup_datetime"] and r["pu_location_id"]:
                out[grain].add((r["pu_location_id"], floor_window(r["pickup_datetime"], size)))
            if r["dropoff_datetime"] and r["do_location_id"]:
                out[grain].add((r["do_location_id"], floor_window(r["dropoff_datetime"], size)))
    return out


def _composite(es, time_field: str, zone_field: str, start, end, interval: str, metrics: bool):
    """Đếm chuyến hợp lệ theo (zone, cửa sổ) trong [start, end) từ realtime-trips."""
    query = {
        "bool": {
            "filter": [
                {"term": {"record_status": "active"}},
                {"range": {time_field: {"gte": esu.iso_ny(start), "lt": esu.iso_ny(end)}}},
            ]
        }
    }
    sub = {"demand_ok": {"filter": {"term": {"is_valid_demand": True}}}}
    if metrics:
        sub.update(
            {
                "fare_ok": {
                    "filter": {"term": {"is_valid_fare": True}},
                    "aggs": {
                        "revenue": {"sum": {"field": "total_amount"}},
                        "avg_fare": {"avg": {"field": "fare_amount"}},
                    },
                },
                "dur_ok": {
                    "filter": {"term": {"is_valid_duration": True}},
                    "aggs": {
                        "avg_duration": {"avg": {"field": "trip_duration_min"}},
                        "avg_distance": {"avg": {"field": "trip_distance"}},
                    },
                },
            }
        )
    sources = [
        {"zone": {"terms": {"field": zone_field}}},
        {
            "w": {
                "date_histogram": {
                    "field": time_field,
                    "fixed_interval": interval,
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
            index=TRIPS_INDEX,
            size=0,
            query=query,
            aggs={"c": {"composite": comp, "aggs": sub}},
        )
        agg = res["aggregations"]["c"]
        for b in agg["buckets"]:
            ws = datetime.fromtimestamp(b["key"]["w"] / 1000, esu.NY).replace(tzinfo=None)
            yield (b["key"]["zone"], ws), b
        after = agg.get("after_key")
        if not after or not agg["buckets"]:
            break


def demand_docs(es, windows: dict[str, set], now: str, zones: dict) -> list[dict]:
    docs = []
    for grain, pairs in windows.items():
        if not pairs:
            continue
        size = GRAINS[grain]
        start = min(w for _, w in pairs)
        end = max(w for _, w in pairs) + size
        pick = dict(_composite(es, "pickup_datetime", "pu_location_id", start, end, grain, True))
        drop = dict(_composite(es, "dropoff_datetime", "do_location_id", start, end, grain, False))
        for zone, ws in pairs:
            p = pick.get((zone, ws))
            borough, name = zones.get(zone, ("Unknown", "Unknown"))
            fare = p["fare_ok"] if p else {}
            duration = p["dur_ok"] if p else {}
            d = drop.get((zone, ws))
            docs.append(
                {
                    "_index": DEMAND_INDEX,
                    "_id": f"{grain}-{zone}-{ws:%Y%m%d%H%M}",
                    "zone_id": zone,
                    "borough": borough,
                    "zone_name": name,
                    "window_start": esu.iso_ny(ws),
                    "window_end": esu.iso_ny(ws + size),
                    "grain": grain,
                    "layer": "realtime",
                    "pickups": p["demand_ok"]["doc_count"] if p else 0,
                    "dropoffs": d["demand_ok"]["doc_count"] if d else 0,
                    "revenue": round(fare.get("revenue", {}).get("value") or 0.0, 2),
                    "avg_fare": fare.get("avg_fare", {}).get("value"),
                    "avg_distance": duration.get("avg_distance", {}).get("value"),
                    "avg_duration_min": duration.get("avg_duration", {}).get("value"),
                    "processed_at": now,
                }
            )
    return docs


def make_batch_handler(rules):
    es = esu.client()
    zone_map = esu.zones()

    def handle(batch: DataFrame, batch_id: int) -> None:
        t0 = time.time()
        now = datetime.now(UTC).isoformat()
        parsed = parse_values(batch.selectExpr("CAST(value AS STRING) AS value")).persist()
        trips = clean_trips(add_derived(trips_of(parsed)), rules)
        rows = [r.asDict() for r in trips.where("quarantine_reason IS NULL").collect()]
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
            ).option("topic", "raw.dlq").save()
            dlq_docs = [
                {"_index": "dlq-records", **r.asDict(), "processed_at": now}
                for r in dlq.select("source", "reason", "detail", "crawled_at").collect()
            ]
            helpers.bulk(es, dlq_docs, raise_on_error=False)
        portal = [
            {
                "_index": "portal-hourly",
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

        if rows:
            actions = (
                {
                    "_index": TRIPS_INDEX,
                    "_id": r["trip_uid"],
                    "version": r["record_version"],
                    "version_type": "external_gte",
                    "_source": trip_doc(r, now),
                }
                for r in rows
            )
            helpers.bulk(es, actions, chunk_size=2000, ignore_status=(409,))
            es.indices.refresh(index=TRIPS_INDEX)
            docs = demand_docs(es, affected_windows(rows), now, zone_map)
            helpers.bulk(es, docs, chunk_size=2000)
        lag = None
        ingested = [r["ingested_at"] for r in rows if r["ingested_at"]]
        if ingested:
            newest = max(ingested).replace(tzinfo=esu.NY)
            lag = (datetime.now(UTC) - newest).total_seconds()
        es.index(
            index="stream-metrics",
            document={
                "@timestamp": now,
                "batch_id": batch_id,
                "trips": len(rows),
                "dlq": bad,
                "portal_rows": len(portal),
                "duration_s": round(time.time() - t0, 2),
                "lag_s": lag,
            },
        )
        log.info("batch %s: %d trips, %d dlq, %.1fs", batch_id, len(rows), bad, time.time() - t0)

    return handle


def kafka_stream(spark, max_offsets: int) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", DEFAULT_KAFKA_BOOTSTRAP)
        .option("subscribe", RAW_TOPICS)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", max_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )


def start_archive(spark, trigger: str):
    """S4: envelope nguyên bản -> bronze/crawl/source=<nguồn>/ingest_date=<ngày>/ (chỉ ghi thêm)."""
    mapping = F.create_map(*[F.lit(x) for kv in TOPIC_SOURCE.items() for x in kv])
    raw = kafka_stream(spark, 5000).select(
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
        .option("checkpointLocation", s3a(CHECKPOINTS, "s4_archive"))
        .partitionBy("source", "ingest_date")
        .trigger(processingTime=trigger)
        .queryName("s4_archive")
        .start()
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trigger", default="10 seconds")
    parser.add_argument("--archive-trigger", default="1 minute")
    parser.add_argument("--max-offsets", type=int, default=300)
    parser.add_argument("--no-archive", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    logging.getLogger("elastic_transport").setLevel(logging.WARNING)

    esu.ensure_templates()
    spark = build_spark_session("speed-layer", extra_configs={"spark.sql.shuffle.partitions": "8"})
    spark.sparkContext.setLogLevel("WARN")
    handler = make_batch_handler(load_rules())
    speed = (
        kafka_stream(spark, args.max_offsets)
        .writeStream.foreachBatch(handler)
        .option("checkpointLocation", s3a(CHECKPOINTS, "s2_speed"))
        .trigger(processingTime=args.trigger)
        .queryName("s2_speed")
        .start()
    )
    if not args.no_archive:
        start_archive(spark, args.archive_trigger)
    speed.awaitTermination()


if __name__ == "__main__":
    main()
