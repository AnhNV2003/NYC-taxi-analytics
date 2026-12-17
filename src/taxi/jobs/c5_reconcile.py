"""C5: đối soát dữ liệu đã crawl với ground truth của simulator, theo giờ ảo x nguồn.

Đọc envelope từ bronze (`bronze/crawl/`, do S4 ghi) hoặc thẳng từ Kafka (batch), chuẩn hoá bằng
adapter S1, khử trùng theo `trip_uid` (giữ version mới nhất) rồi so với
`dataset/sim_store/truth/` và `dataset/sim_store/portal/`.

- Chuyến: nhóm theo giờ ảo của `first_available_at`. Chỉ so các chuyến đã công bố trước
  `cutoff = until - lag` để không tính dữ liệu đang trên đường là "mất".
- Portal: so từng (giờ, zone) đã cào với đáp án, trong các giờ crawler đã cào tới.
- Kết quả: in tóm tắt, ghi ES `crawler-reconcile` (id = giờ-nguồn, chạy lại thì ghi đè).
- Bản ghi mất nằm trong khoảng crawler đã báo (`crawler-gaps`, vd quá hạn lưu ở nguồn) tính vào
  `missing_in_gap`: mất có chủ đích, đã được báo. `missing` chỉ còn phần mất không giải thích được.
  Exit code 1 nếu còn `missing` trong giờ đã trọn trong cửa sổ (trừ khi `--no-fail`).

Chạy: `python -m taxi.jobs.c5_reconcile [--until 2023-09-01T20:00] [--from kafka|bronze]`.
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import requests
from pyarrow import fs
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from project_config import DEFAULT_KAFKA_BOOTSTRAP, PROJECT_ROOT
from taxi.adapters.spark import dlq_of, parse_values, portal_of, trips_of
from taxi.dedupe import latest_version
from taxi.storage import BRONZE_CRAWL, key, object_store, s3a

NY = ZoneInfo("America/New_York")
SIM_URL = os.environ.get("SIM_URL", "http://localhost:8000")
SIM_STORE = PROJECT_ROOT / "dataset" / "sim_store"
# trên cụm, executor đọc truth từ Silo (s3a://...) thay vì đĩa local của driver
SIM_STORE_URI = os.environ.get("SIM_STORE_URI", f"file://{SIM_STORE}").rstrip("/")
TOPICS = ["raw.curb.api", "raw.cmt.files", "raw.mh.push", "raw.portal.html"]
INDEX = "crawler-reconcile"
GAPS_INDEX = "crawler-gaps"
GAP_SCHEMA = "source string, gap_start timestamp, gap_end timestamp"
UID_RE = r"(\d{6}-\d{9})"  # trip_uid trong đoạn trích của bản ghi hỏng
TRIP_METRICS = [
    "expected",
    "crawled",
    "missing",
    "missing_in_gap",
    "extra",
    "duplicates",
    "wrong_final_version",
    "corrupt_in_dlq",
]
PORTAL_METRICS = ["expected", "crawled", "missing", "missing_in_gap", "extra", "mismatch"]
ES_PROPERTIES = {
    "hour": {"type": "date"},
    "source": {"type": "keyword"},
    "complete": {"type": "boolean"},
    "until": {"type": "date"},
    "run_at": {"type": "date"},
    **{m: {"type": "long"} for m in TRIP_METRICS + PORTAL_METRICS},
}


# ---------------------------------------------------------------- đọc dữ liệu
def sim_now() -> datetime:
    resp = requests.get(f"{SIM_URL}/clock", timeout=10)
    resp.raise_for_status()
    return datetime.fromisoformat(resp.json()["virtual_now"])


def bronze_exists(s3: fs.S3FileSystem | None = None) -> bool:
    info = (s3 or object_store()).get_file_info(key(BRONZE_CRAWL))
    return info.type == fs.FileType.Directory


def read_raw(spark: SparkSession, origin: str) -> DataFrame:
    """Cột `value` = envelope JSON, từ bronze (mặc định) hoặc Kafka."""
    if origin == "bronze" and bronze_exists():
        return spark.read.parquet(s3a(BRONZE_CRAWL)).select("value")
    if origin == "bronze":
        print("bronze/crawl chưa có, đọc thẳng Kafka")
    return (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", DEFAULT_KAFKA_BOOTSTRAP)
        .option("subscribe", ",".join(TOPICS))
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
        .select(F.col("value").cast("string").alias("value"))
    )


def read_truth(spark: SparkSession, name: str) -> DataFrame:
    df = spark.read.parquet(f"{SIM_STORE_URI}/{name}")
    # parquet của simulator là timestamp_ntz (giờ New York) -> timestamp theo session timezone
    for field in df.schema.fields:
        if field.dataType.typeName() == "timestamp_ntz":
            df = df.withColumn(field.name, F.col(field.name).cast("timestamp"))
    return df


def read_gaps(spark: SparkSession) -> DataFrame:
    """Khoảng mất crawler đã báo (giờ ảo New York), từ ES `crawler-gaps`."""
    from elasticsearch import helpers

    from taxi.es import client

    es = client()
    rows = []
    if es.indices.exists(index=GAPS_INDEX):
        for hit in helpers.scan(es, index=GAPS_INDEX, query={"query": {"match_all": {}}}):
            doc = hit["_source"]
            rows.append(
                (
                    doc["source"],
                    datetime.fromisoformat(doc["gap_start"]),
                    datetime.fromisoformat(doc["gap_end"]),
                )
            )
    return spark.createDataFrame(rows, GAP_SCHEMA)


def _in_gap(df: DataFrame, gaps: DataFrame | None, time_col: str) -> DataFrame:
    """Thêm cột `in_gap`: thời điểm `time_col` nằm trong một khoảng đã báo của cùng nguồn."""
    if gaps is None:
        return df.withColumn("in_gap", F.lit(False))
    g = gaps.select(
        F.col("source").alias("g_source"), F.col("gap_start"), F.col("gap_end")
    ).distinct()
    cond = (
        (F.col("source") == F.col("g_source"))
        & (F.col(time_col) >= F.col("gap_start"))
        & (F.col(time_col) < F.col("gap_end"))
    )
    hit = (
        df.select("source", time_col)
        .distinct()
        .join(F.broadcast(g), cond)
        .select("source", time_col)
        .distinct()
        .withColumn("in_gap", F.lit(True))
    )
    return df.join(hit, ["source", time_col], "left").fillna(False, subset=["in_gap"])


# ---------------------------------------------------------------- đối soát
def _ts(value: datetime) -> Column:
    return F.expr(f"TIMESTAMP'{value:%Y-%m-%d %H:%M:%S}'")


def _count(cond: Column) -> Column:
    return F.sum(F.when(cond, 1).otherwise(0))


def trip_report(
    parsed: DataFrame,
    truth: DataFrame,
    cutoff: datetime,
    since: datetime | None = None,
    gaps: DataFrame | None = None,
) -> DataFrame:
    """Một dòng mỗi (hour, source) với các chỉ số TRIP_METRICS."""
    trips = trips_of(parsed)
    dups = (
        trips.groupBy("trip_uid", "record_version")
        .count()
        .groupBy("trip_uid")
        .agg(F.sum(F.col("count") - 1).alias("dup_rows"))
    )
    latest = latest_version(trips).select(
        "trip_uid",
        F.col("source").alias("crawled_source"),
        "record_version",
        "record_status",
        "pickup_datetime",
    )
    dlq = (
        dlq_of(parsed)
        .select(F.regexp_extract("excerpt", UID_RE, 1).alias("trip_uid"))
        .where("trip_uid != ''")
        .distinct()
        .withColumn("in_dlq", F.lit(True))
    )
    due = truth.where(F.col("first_available_at") <= _ts(cutoff))
    if since is not None:
        due = due.where(F.col("first_available_at") >= _ts(since))
    joined = (
        _in_gap(due, gaps, "first_available_at")
        .join(latest, "trip_uid", "left")
        .join(dlq, "trip_uid", "left")
        .join(dups, "trip_uid", "left")
    )
    crawled = F.col("record_version").isNotNull()
    final_due = (F.col("final_available_at") <= _ts(cutoff)) & ~F.col("any_corrupt")
    status_ok = (F.col("final_status") == "voided") == (F.col("record_status") == "voided")
    wrong = crawled & final_due & ((F.col("record_version") != F.col("final_version")) | ~status_ok)
    lost = ~crawled & F.col("in_dlq").isNull()
    expected = joined.groupBy(
        F.date_trunc("hour", "first_available_at").alias("hour"), "source"
    ).agg(
        F.count("*").alias("expected"),
        _count(crawled).alias("crawled"),
        _count(lost & ~F.col("in_gap")).alias("missing"),
        _count(lost & F.col("in_gap")).alias("missing_in_gap"),
        F.sum(F.coalesce("dup_rows", F.lit(0))).alias("duplicates"),
        _count(wrong).alias("wrong_final_version"),
        _count(F.col("in_dlq").isNotNull()).alias("corrupt_in_dlq"),
    )
    # uid lạ: crawl được nhưng không có trong ground truth (nhóm theo giờ đón)
    extra = (
        latest.join(truth.select("trip_uid"), "trip_uid", "left_anti")
        .groupBy(
            F.date_trunc("hour", "pickup_datetime").alias("hour"),
            F.col("crawled_source").alias("source"),
        )
        .agg(F.count("*").alias("extra"))
    )
    return expected.join(extra, ["hour", "source"], "full").fillna(0, subset=TRIP_METRICS)


def portal_report(
    parsed: DataFrame, truth: DataFrame, cutoff: datetime, gaps: DataFrame | None = None
) -> DataFrame:
    """Một dòng mỗi giờ (source = portal) với các chỉ số PORTAL_METRICS."""
    crawled = (
        portal_of(parsed)
        .dropDuplicates(["hour", "zone"])
        .select("hour", "zone", F.col("trips").alias("c_trips"), "revenue", "avg_fare", "avg_tip")
        .withColumnsRenamed({"revenue": "c_rev", "avg_fare": "c_fare", "avg_tip": "c_tip"})
    )
    last_hour = _ts(cutoff.replace(minute=0, second=0, microsecond=0) - timedelta(hours=1))
    first_hour = crawled.agg(F.min("hour")).first()[0]
    if first_hour is None:
        return crawled.sparkSession.createDataFrame(
            [], "hour timestamp, source string, " + ", ".join(f"{m} long" for m in PORTAL_METRICS)
        )
    due = truth.where((F.col("hour") >= _ts(first_hour)) & (F.col("hour") <= last_hour))
    j = due.join(crawled.where(F.col("hour") <= last_hour), ["hour", "zone"], "full")
    j = _in_gap(j.withColumn("source", F.lit("portal")), gaps, "hour")
    t = F.col("trips")
    # trang hiển thị `1.2k`: chấp nhận sai số làm tròn
    trips_ok = F.when(t >= 1000, F.abs(F.col("c_trips") - t) <= 50).otherwise(F.col("c_trips") == t)
    money_ok = (
        (F.abs(F.col("c_rev") - F.col("revenue")) <= 0.01)
        & (F.abs(F.col("c_fare") - F.col("avg_fare")) <= 0.01)
        & (F.abs(F.col("c_tip") - F.col("avg_tip")) <= 0.01)
    )
    both = t.isNotNull() & F.col("c_trips").isNotNull()
    lost = t.isNotNull() & F.col("c_trips").isNull()
    return j.groupBy("hour", "source").agg(
        _count(t.isNotNull()).alias("expected"),
        _count(F.col("c_trips").isNotNull()).alias("crawled"),
        _count(lost & ~F.col("in_gap")).alias("missing"),
        _count(lost & F.col("in_gap")).alias("missing_in_gap"),
        _count(t.isNull()).alias("extra"),
        _count(both & ~(trips_ok & money_ok)).alias("mismatch"),
    )


# ---------------------------------------------------------------- kết quả
def to_docs(rows: list[dict], cutoff: datetime, until: datetime) -> list[dict]:
    run_at = datetime.now(UTC).isoformat()
    docs = []
    for row in rows:
        hour = row["hour"]
        complete = row["source"] == "portal" or hour + timedelta(hours=1) <= cutoff
        docs.append(
            {
                **{k: v for k, v in row.items() if v is not None},
                "id": f"{hour:%Y%m%dT%H}-{row['source']}",
                "hour": hour.replace(tzinfo=NY).isoformat(),
                "complete": complete,
                "until": until.replace(tzinfo=NY).isoformat(),
                "run_at": run_at,
            }
        )
    return sorted(docs, key=lambda d: d["id"])


def failing(docs: list[dict]) -> list[dict]:
    """Giờ đã trọn trong cửa sổ mà vẫn còn bản ghi mất không nằm trong khoảng đã báo."""
    return [d for d in docs if d["complete"] and d["missing"] > 0]


def summary(docs: list[dict]) -> str:
    lines = []
    for source in sorted({d["source"] for d in docs}):
        part = [d for d in docs if d["source"] == source]
        metrics = PORTAL_METRICS if source == "portal" else TRIP_METRICS
        totals = {m: sum(d[m] for d in part) for m in metrics}
        lines.append(
            f"{source:7s} {len(part):3d} giờ  " + "  ".join(f"{k}={v}" for k, v in totals.items())
        )
    for d in failing(docs):
        lines.append(f"  THIẾU {d['id']}: missing={d['missing']} / expected={d['expected']}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--until", type=datetime.fromisoformat, help="giờ ảo (mặc định /clock)")
    parser.add_argument(
        "--since", type=datetime.fromisoformat, help="chỉ so chuyến công bố từ mốc này (giờ ảo)"
    )
    parser.add_argument("--lag-minutes", type=float, default=15, help="độ trễ cho phép (phút ảo)")
    parser.add_argument("--from", dest="origin", choices=["bronze", "kafka"], default="bronze")
    parser.add_argument("--no-es", action="store_true", help="không ghi Elasticsearch")
    parser.add_argument("--no-fail", action="store_true", help="luôn exit 0")
    args = parser.parse_args(argv)

    from spark_session import build_spark_session

    # lấy giờ ảo TRƯỚC khi đọc dữ liệu: mọi thứ crawl tới lúc đó đã nằm trong Kafka/bronze
    until = args.until or sim_now()
    cutoff = until - timedelta(minutes=args.lag_minutes)
    spark = build_spark_session("c5_reconcile")
    parsed = parse_values(read_raw(spark, args.origin)).cache()
    gaps = read_gaps(spark)
    trips = trip_report(parsed, read_truth(spark, "truth"), cutoff, args.since, gaps)
    portal = portal_report(parsed, read_truth(spark, "portal"), cutoff, gaps)
    rows = [r.asDict() for r in trips.unionByName(portal, allowMissingColumns=True).collect()]
    parsed.unpersist()
    spark.stop()

    docs = to_docs(rows, cutoff, until)
    print(f"C5 until={until:%Y-%m-%d %H:%M} cutoff={cutoff:%Y-%m-%d %H:%M}")
    print(summary(docs))
    if not args.no_es and docs:
        from taxi.es import index_docs

        n = index_docs(INDEX, docs, "id", ES_PROPERTIES)
        print(f"ES {INDEX}: {n} document")
    return 1 if failing(docs) and not args.no_fail else 0


if __name__ == "__main__":
    sys.exit(main())
