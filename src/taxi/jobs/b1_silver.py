"""B1 + DC5: bronze -> silver (`trips_clean` + `trips_quarantine`).

Lịch sử: xử lý từng file bronze (1 file = 1 partition `year/month` theo tháng của file), kiểm
`bronze = silver + quarantine`, ghi manifest `silver/_manifest/<YYYY-MM>.json`. Chạy tăng dần:
tháng đã có manifest cùng rule version và đếm khớp thì bỏ qua; `--force` để tính lại.

Crawl: `write_crawl` nhận DataFrame đã ở BASE_SCHEMA (adapter S1 lo phần chuyển đổi).
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import UTC, datetime

import pyarrow.parquet as pq
from pyarrow import fs
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from project_config import SIM_START
from spark_session import build_spark_session
from taxi.cleaning import Rulebook, clean_trips, load_rules, split_quarantine
from taxi.dedupe import dedupe_historical, latest_version
from taxi.jobs.common import JOB_CONFIGS, default_run_id
from taxi.schema import add_derived, period_of, read_trip_file
from taxi.storage import (
    BRONZE_HISTORICAL,
    SILVER_QUARANTINE,
    SILVER_TRIPS,
    key,
    object_store,
    s3a,
)

MANIFEST = "silver/_manifest"
# ~25 byte/dòng sau nén: 7.5 triệu dòng ≈ 190 MB mỗi file (mục tiêu 128-256 MB)
ROWS_PER_FILE = 7_500_000
SPARK_CONFIGS = {**JOB_CONFIGS, "spark.sql.sources.partitionOverwriteMode": "dynamic"}


def prepare(df: DataFrame, rules: Rulebook, dedupe=dedupe_historical) -> DataFrame:
    """BASE_SCHEMA -> cột suy diễn, khử trùng, áp rulebook (còn cột `quarantine_reason`)."""
    return clean_trips(dedupe(add_derived(df)), rules)


def process_frame(
    df: DataFrame, rules: Rulebook, dedupe=dedupe_historical
) -> tuple[DataFrame, DataFrame]:
    """BASE_SCHEMA -> (clean, quarantine); dữ liệu crawl dùng `dedupe=latest_version`."""
    return split_quarantine(prepare(df, rules, dedupe))


def with_period(df: DataFrame, period: str, run_id: str) -> DataFrame:
    """Cột partition `year/month` theo tháng của file nguồn (không theo pickup) + lineage."""
    year, month = map(int, period.split("-"))
    return (
        df.withColumn("year", F.lit(year))
        .withColumn("month", F.lit(month))
        .withColumn("batch_run_id", F.lit(run_id))
    )


def write_partitions(df: DataFrame, path: str, rows: int) -> None:
    """Ghi đè đúng các partition `year/month` có trong df; file sắp xếp theo pickup_datetime."""
    n_files = max(1, round(rows / ROWS_PER_FILE))
    (
        df.repartitionByRange(n_files, "year", "month", "pickup_datetime")
        .sortWithinPartitions("year", "month", "pickup_datetime")
        .write.mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .option("compression", "zstd")
        .partitionBy("year", "month")
        .parquet(path)
    )


# ---- Đếm dòng bằng footer parquet (pyarrow, không cần Spark) ----


def parquet_rows(s3: fs.S3FileSystem, path: str) -> int:
    """Tổng số dòng của một file hoặc mọi file *.parquet trong một thư mục; thiếu thì 0."""
    info = s3.get_file_info(path)
    if info.type == fs.FileType.File:
        files = [path]
    elif info.type == fs.FileType.Directory:
        selector = fs.FileSelector(path, recursive=True)
        files = [f.path for f in s3.get_file_info(selector) if f.path.endswith(".parquet")]
    else:
        return 0
    total = 0
    for file in files:
        with s3.open_input_file(file) as handle:
            total += pq.ParquetFile(handle).metadata.num_rows
    return total


def partition_key(prefix: str, period: str) -> str:
    year, month = map(int, period.split("-"))
    return key(prefix, f"year={year}", f"month={month}")


def read_manifest(s3: fs.S3FileSystem, period: str) -> dict | None:
    path = key(MANIFEST, f"{period}.json")
    if s3.get_file_info(path).type != fs.FileType.File:
        return None
    with s3.open_input_stream(path) as handle:
        return json.loads(handle.read())


def write_manifest(s3: fs.S3FileSystem, period: str, data: dict) -> None:
    with s3.open_output_stream(key(MANIFEST, f"{period}.json")) as handle:
        handle.write(json.dumps(data, indent=2).encode())


def silver_counts(s3: fs.S3FileSystem, period: str) -> tuple[int, int]:
    return (
        parquet_rows(s3, partition_key(SILVER_TRIPS, period)),
        parquet_rows(s3, partition_key(SILVER_QUARANTINE, period)),
    )


def is_up_to_date(manifest: dict | None, version: str, bronze: int, silver: int, quar: int) -> bool:
    """Tháng đã xử lý xong với cùng rule version và số dòng thực tế vẫn khớp manifest."""
    return (
        manifest is not None
        and manifest.get("dq_rule_version") == version
        and manifest.get("rows_bronze") == bronze
        and manifest.get("rows_silver") == silver
        and manifest.get("rows_quarantine") == quar
        and bronze == silver + quar
    )


def check_counts(label: str, bronze: int, silver: int, quarantine: int) -> None:
    if bronze != silver + quarantine:
        raise RuntimeError(
            f"{label}: bronze {bronze:,} != silver {silver:,} + quarantine {quarantine:,}"
        )


def write_silver(full: DataFrame, s3: fs.FileSystem, expected: dict[str, int]) -> tuple[int, int]:
    """Đối soát từng tháng trước và sau ghi. Bên gọi đã lưu tạm full."""
    groups = (
        full.groupBy("year", "month")
        .agg(
            F.count_if(F.col("quarantine_reason").isNull()).alias("clean"),
            F.count_if(F.col("quarantine_reason").isNotNull()).alias("rejected"),
        )
        .collect()
    )
    counts = {f"{r.year:04d}-{r.month:02d}": (r.clean, r.rejected) for r in groups}
    if counts.keys() - expected.keys():
        raise RuntimeError("Có tháng nằm ngoài phạm vi ghi Silver")
    for period, rows in expected.items():
        check_counts(period, rows, *counts.setdefault(period, (0, 0)))

    totals = []
    outputs = zip(split_quarantine(full), (SILVER_TRIPS, SILVER_QUARANTINE), strict=True)
    for i, (df, prefix) in enumerate(outputs):
        n = sum(pair[i] for pair in counts.values())
        totals.append(n)
        if n:
            write_partitions(df, s3a(prefix), n)
        # Dynamic overwrite bỏ qua partition không có dòng mới.
        for period, pair in counts.items():
            if not pair[i]:
                path = partition_key(prefix, period)
                if s3.get_file_info(path).type == fs.FileType.Directory:
                    s3.delete_dir_contents(path)

    for period, pair in counts.items():
        actual = silver_counts(s3, period)
        if actual != pair:
            raise RuntimeError(f"{period}: số dòng đã ghi {actual}, dự kiến {pair}")
    return totals[0], totals[1]


# ---- Lịch sử ----


def bronze_periods(s3: fs.S3FileSystem, start: str, end: str) -> dict[str, str]:
    """{YYYY-MM: key} các file bronze lịch sử trong [start, end] (gồm cả end)."""
    selector = fs.FileSelector(key(BRONZE_HISTORICAL), recursive=True)
    out = {}
    for info in s3.get_file_info(selector):
        if info.type == fs.FileType.File and info.path.endswith(".parquet"):
            period = period_of(info.path)
            if start <= period <= end:
                if period in out:
                    raise ValueError(f"Nhiều file Bronze cùng tháng {period}")
                out[period] = info.path
    return dict(sorted(out.items()))


def process_period(
    spark: SparkSession,
    s3: fs.S3FileSystem,
    period: str,
    path: str,
    rules: Rulebook,
    run_id: str,
    batch_cutoff: str | None = None,
) -> dict:
    started = time.monotonic()
    bronze = parquet_rows(s3, path)
    df = read_trip_file(spark, "s3a://" + path, with_time_flags=True)
    # persist trước khi tách để không chạy lại window khử trùng cho mỗi đầu ra
    full = with_period(prepare(df, rules), period, run_id).persist(StorageLevel.DISK_ONLY)
    try:
        eligible = full
        deferred = 0
        if batch_cutoff:
            # Dòng hỏng vẫn cần cách ly, kể cả khi không xác định được giờ đón.
            later = F.col("quarantine_reason").isNull() & (
                F.col("pickup_datetime") >= F.lit(batch_cutoff).cast("timestamp")
            )
            deferred = full.where(later).count()
            eligible = full.where(~later)
        silver, quar = write_silver(eligible, s3, {period: bronze - deferred})
    finally:
        full.unpersist()
    return {
        "period": period,
        "source_file": "s3a://" + path,
        "rows_bronze": bronze,
        "rows_deferred": deferred,
        "batch_cutoff": batch_cutoff,
        "rows_silver": silver,
        "rows_quarantine": quar,
        "dq_rule_version": rules.version,
        "run_id": run_id,
        "written_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "duration_s": round(time.monotonic() - started, 1),
    }


def run_historical(
    spark: SparkSession,
    start: str,
    end: str,
    run_id: str,
    force: bool = False,
    batch_cutoff: str | None = None,
) -> list[dict]:
    s3 = object_store()
    rules = load_rules()
    periods = bronze_periods(s3, start, end)
    if not periods:
        raise RuntimeError(f"Không có file bronze nào trong {start}..{end}")
    results = []
    for period, path in periods.items():
        if not force:
            silver, quar = silver_counts(s3, period)
            manifest = read_manifest(s3, period)
            if (
                is_up_to_date(manifest, rules.version, parquet_rows(s3, path), silver, quar)
                and manifest.get("source_file") == "s3a://" + path
                and (
                    not batch_cutoff
                    or (
                        manifest.get("batch_cutoff")
                        and datetime.fromisoformat(manifest["batch_cutoff"])
                        <= datetime.fromisoformat(batch_cutoff)
                    )
                )
            ):
                print(f"skip {period}: đã có (rule {rules.version})", flush=True)
                results.append({**manifest, "skipped": True})
                continue
        result = process_period(spark, s3, period, path, rules, run_id, batch_cutoff)
        write_manifest(s3, period, result)
        print(
            f"{period}: bronze {result['rows_bronze']:,} = silver {result['rows_silver']:,}"
            f" + quarantine {result['rows_quarantine']:,} + chờ {result['rows_deferred']:,}"
            f" ({result['duration_s']}s)",
            flush=True,
        )
        results.append(result)
    return results


# ---- Crawl (dữ liệu từ adapter S1, đã archive ở bronze/crawl) ----


def crawl_period_col(sim_start: str = SIM_START) -> tuple:
    """`year/month` theo tháng pickup, không sớm hơn SIM_START (không chạm partition lịch sử)."""
    floor = F.lit(f"{sim_start[:7]}-01").cast("date")
    pickup_month = F.trunc(F.to_date("pickup_datetime"), "month")
    month = F.greatest(F.coalesce(pickup_month, floor), floor)
    return F.year(month), F.month(month)


def prepare_crawl(
    crawl_df: DataFrame,
    run_id: str,
    rules: Rulebook,
    cutoff: str | None = None,
    sim_start: str = SIM_START,
) -> DataFrame:
    """crawl_df (BASE_SCHEMA, đủ mọi phiên bản) -> bản mới nhất mỗi `trip_uid` (C7), đã áp rulebook,
    có `year/month` + lineage. `cutoff` chỉ giữ pickup < cutoff."""
    if cutoff:
        crawl_df = crawl_df.where(F.col("pickup_datetime") < F.lit(cutoff).cast("timestamp"))
    year, month = crawl_period_col(sim_start)
    return (
        prepare(crawl_df, rules, dedupe=latest_version)
        .withColumn("year", year)
        .withColumn("month", month)
        .withColumn("batch_run_id", F.lit(run_id))
    )


def write_crawl(
    spark: SparkSession, crawl_df: DataFrame, run_id: str, cutoff: str | None = None
) -> dict:
    """Ghi phần crawl vào silver, ghi đè các tháng pickup có trong crawl_df.

    crawl_df phải chứa **toàn bộ** bản ghi crawl của các tháng đó (mọi phiên bản), vì partition bị
    ghi đè nguyên khối. Báo lỗi nếu số bản mới nhất != silver + quarantine.
    """
    rules = load_rules()
    full = prepare_crawl(crawl_df, run_id, rules, cutoff).persist(StorageLevel.DISK_ONLY)
    try:
        expected = {
            f"{r.year:04d}-{r.month:02d}": r["count"]
            for r in full.groupBy("year", "month").count().collect()
        }
        latest = sum(expected.values())
        n_clean, n_quarantine = write_silver(full, object_store(), expected)
    finally:
        full.unpersist()
    return {"rows_latest": latest, "rows_silver": n_clean, "rows_quarantine": n_quarantine}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", default="2016-01", help="Tháng đầu, YYYY-MM")
    parser.add_argument("--end", default="9999-12", help="Tháng cuối (gồm cả tháng này), YYYY-MM")
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--force", action="store_true", help="Tính lại cả tháng đã có")
    args = parser.parse_args()
    run_id = args.run_id or default_run_id("b1")
    spark = build_spark_session("b1-silver", extra_configs=SPARK_CONFIGS)
    started = time.monotonic()
    try:
        results = run_historical(spark, args.start, args.end, run_id, args.force)
    finally:
        spark.stop()
    totals = {
        k: sum(r[k] for r in results) for k in ("rows_bronze", "rows_silver", "rows_quarantine")
    }
    done = sum(not r.get("skipped") for r in results)
    print(
        f"done run_id={run_id}: {done} processed, {len(results) - done} skipped,"
        f" bronze {totals['rows_bronze']:,} = silver {totals['rows_silver']:,}"
        f" + quarantine {totals['rows_quarantine']:,} in {time.monotonic() - started:.0f}s"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
