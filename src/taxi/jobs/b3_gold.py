"""B3: silver -> gold batch views (`gold/<view>/`, parquet) + `gold/_manifest.json`.

Mỗi view là một hàm nhận DataFrame silver, dùng lại được trong test và ML. Chỉ dùng dòng có
pickup < `cutoff` (mặc định SIM_START). Các view hồ sơ (baseline, net flow, earnings, profile) tính
trên lưới zone × giờ đầy đủ (kể cả giờ 0 chuyến) của `weeks` tuần ngay trước cutoff.
B5 (`taxi.jobs.b5_enrich`) gắn thuộc tính zone, thời tiết, ngày lễ vào `zone_hourly_demand` và
`daily_kpi`.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from project_config import DEFAULT_ZONE_LOOKUP_PATH, SIM_START
from spark_session import build_spark_session
from taxi.columns import UNKNOWN_ZONES
from taxi.jobs.b1_silver import parquet_rows
from taxi.jobs.b5_enrich import Reference, enrich_daily, enrich_hourly, load_reference
from taxi.jobs.common import JOB_CONFIGS, default_run_id
from taxi.storage import GOLD, SILVER_QUARANTINE, SILVER_TRIPS, key, object_store, s3a

DEFAULT_WEEKS = 8
NY = ZoneInfo("America/New_York")


# ---- Tiện ích ----


def zone_lookup(spark: SparkSession, path: str = DEFAULT_ZONE_LOOKUP_PATH) -> DataFrame:
    """zone_id, borough, zone_name (bỏ zone 264/265)."""
    raw = spark.read.option("header", True).csv(path)
    return raw.select(
        F.col("LocationID").cast("int").alias("zone_id"),
        F.col("Borough").alias("borough"),
        F.col("Zone").alias("zone_name"),
    ).where(~F.col("zone_id").isin(*UNKNOWN_ZONES))


def parse_cutoff(text: str) -> datetime:
    """ISO-8601 (có hoặc không offset) -> datetime giờ New York không kèm tzinfo."""
    value = datetime.fromisoformat(text)
    if value.tzinfo is not None:
        value = value.astimezone(NY).replace(tzinfo=None)
    return value


def iso_ny(value: datetime) -> str:
    """Giờ New York không tzinfo -> ISO-8601 kèm offset, ví dụ 2023-09-01T00:00:00-04:00."""
    return value.replace(tzinfo=NY).isoformat()


def ts(value: datetime) -> Column:
    """Literal timestamp hiểu theo giờ New York (session timezone)."""
    return F.lit(value.strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp")


def ratio(num: Column, den: Column, digits: int = 4) -> Column:
    return F.round(F.try_divide(num, den), digits)


def sum_if(cond: Column, value: Column | None = None) -> Column:
    return F.sum(F.when(cond, value if value is not None else F.lit(1)).otherwise(0))


def avg_if(cond: Column, value: Column) -> Column:
    return F.avg(F.when(cond, value))


def avg_fare_if(cond: Column) -> Column:
    # Tránh lệch một cent khi Spark thay đổi thứ tự cộng giữa các partition.
    fares = F.col("fare_amount").cast("decimal(18,6)")
    return F.round(avg_if(cond, fares), 2).cast("double")


def hour_start(ts: str) -> Column:
    return F.date_trunc("hour", F.col(ts))


def day_type(ts: Column) -> Column:
    return F.when(F.weekday(ts) >= 5, "weekend").otherwise("weekday")


def valid(*purposes: str) -> Column:
    """Dòng hợp lệ cho mọi mục đích đã nêu (cột `is_valid_*`)."""
    cond = F.col(f"is_valid_{purposes[0]}")
    for purpose in purposes[1:]:
        cond = cond & F.col(f"is_valid_{purpose}")
    return cond


# ---- View theo zone × giờ ----


def zone_hourly_demand(silver: DataFrame, zones: DataFrame) -> DataFrame:
    """zone × giờ: pickups/dropoffs (is_valid_demand), doanh thu và giá (is_valid_fare),
    quãng đường/thời lượng (is_valid_duration). Không có zone 264/265."""
    demand, fare, duration = valid("demand"), valid("fare"), valid("duration")
    pick = (
        silver.withColumn("window_start", hour_start("pickup_datetime"))
        .groupBy(F.col("pu_location_id").alias("zone_id"), "window_start")
        .agg(
            sum_if(demand).alias("pickups"),
            F.round(sum_if(fare, F.col("total_amount")), 2).alias("revenue"),
            avg_fare_if(fare).alias("avg_fare"),
            F.round(avg_if(duration, F.col("trip_distance")), 3).alias("avg_distance"),
            F.round(avg_if(duration, F.col("trip_duration_min")), 2).alias("avg_duration_min"),
        )
    )
    drop = (
        silver.where(demand)
        .withColumn("window_start", hour_start("dropoff_datetime"))
        .groupBy(F.col("do_location_id").alias("zone_id"), "window_start")
        .agg(F.count("*").alias("dropoffs"))
    )
    out = (
        pick.join(drop, ["zone_id", "window_start"], "full")
        .join(zones, "zone_id")
        .fillna(0, ["pickups", "dropoffs"])
        .fillna(0.0, ["revenue"])
        .withColumn("window_end", F.col("window_start") + F.expr("INTERVAL 1 HOUR"))
    )
    return out.select(
        "zone_id",
        "borough",
        "zone_name",
        "window_start",
        "window_end",
        F.col("pickups").cast("long"),
        F.col("dropoffs").cast("long"),
        "revenue",
        "avg_fare",
        "avg_distance",
        "avg_duration_min",
    ).where((F.col("pickups") > 0) | (F.col("dropoffs") > 0))


def od_daily(silver: DataFrame, zones: DataFrame) -> DataFrame:
    """Cặp zone đón–trả × ngày: số chuyến (is_valid_demand), giá TB (is_valid_fare)."""
    pu = zones.select(
        F.col("zone_id").alias("pu_zone_id"),
        F.col("borough").alias("pu_borough"),
        F.col("zone_name").alias("pu_zone_name"),
    )
    do = zones.select(
        F.col("zone_id").alias("do_zone_id"),
        F.col("borough").alias("do_borough"),
        F.col("zone_name").alias("do_zone_name"),
    )
    fare, duration = valid("fare"), valid("duration")
    return (
        silver.where(valid("demand"))
        .groupBy(
            F.col("pickup_date").alias("date"),
            F.col("pu_location_id").alias("pu_zone_id"),
            F.col("do_location_id").alias("do_zone_id"),
        )
        .agg(
            F.count("*").alias("trips"),
            avg_fare_if(fare).alias("avg_fare"),
            F.round(avg_if(duration, F.col("trip_duration_min")), 2).alias("avg_duration_min"),
        )
        .join(pu, "pu_zone_id")
        .join(do, "do_zone_id")
        .select(
            "date",
            "pu_zone_id",
            "pu_borough",
            "pu_zone_name",
            "do_zone_id",
            "do_borough",
            "do_zone_name",
            "trips",
            "avg_fare",
            "avg_duration_min",
        )
    )


# ---- KPI ngày / tháng (tổng cộng dồn được, nên tháng tính từ ngày) ----


def kpi_sums(silver: DataFrame) -> DataFrame:
    """Tổng theo ngày (pickup_date), cộng được sang tháng. Tip chỉ tính chuyến trả thẻ
    (tip_recorded); thống kê thanh toán bỏ payment_type 0/null."""
    demand, fare, duration = valid("demand"), valid("fare"), valid("duration")
    tip = valid("tip") & F.col("tip_recorded")
    payment_known = demand & F.coalesce(F.col("payment_type") != 0, F.lit(False))
    return silver.groupBy(F.col("pickup_date").alias("date")).agg(
        sum_if(demand).alias("trips"),
        sum_if(fare).alias("n_fare"),
        sum_if(fare, F.col("total_amount")).alias("revenue"),
        sum_if(fare, F.col("fare_amount")).alias("fare_sum"),
        sum_if(tip, F.col("tip_amount")).alias("tip_sum"),
        sum_if(tip, F.col("fare_amount")).alias("tip_fare_sum"),
        sum_if(payment_known).alias("n_payment"),
        sum_if(payment_known & (F.col("payment_type") == 1)).alias("n_card"),
        sum_if(duration).alias("n_duration"),
        sum_if(duration, F.col("trip_distance")).alias("distance_sum"),
        sum_if(duration, F.col("trip_duration_min")).alias("duration_sum"),
        sum_if(fare, F.coalesce("congestion_surcharge", F.lit(0.0))).alias("congestion_sum"),
        sum_if(fare, F.coalesce("cbd_congestion_fee", F.lit(0.0))).alias("cbd_sum"),
        sum_if(fare, F.coalesce("airport_fee", F.lit(0.0))).alias("airport_fee_sum"),
    )


def _kpi_finish(sums: DataFrame, key_col: str) -> DataFrame:
    c = F.col
    return sums.select(
        key_col,
        c("trips").cast("long").alias("trips"),
        F.round("revenue", 2).alias("revenue"),
        ratio(c("fare_sum"), c("n_fare"), 2).alias("avg_fare"),
        ratio(c("tip_sum"), c("tip_fare_sum")).alias("tip_pct"),
        ratio(c("n_card"), c("n_payment")).alias("card_share"),
        ratio(c("distance_sum"), c("n_duration"), 3).alias("avg_distance"),
        ratio(c("duration_sum"), c("n_duration"), 2).alias("avg_duration_min"),
        ratio(c("distance_sum"), c("duration_sum") / 60.0, 2).alias("avg_speed_mph"),
        F.round("congestion_sum", 2).alias("congestion_fee_total"),
        F.round("cbd_sum", 2).alias("cbd_fee_total"),
        F.round("airport_fee_sum", 2).alias("airport_fee_total"),
    )


def daily_kpi(sums: DataFrame) -> DataFrame:
    return _kpi_finish(sums, "date")


def monthly_trend(sums: DataFrame) -> DataFrame:
    metrics = [c for c in sums.columns if c != "date"]
    monthly = sums.groupBy(F.trunc("date", "month").alias("month")).agg(
        *[F.sum(c).alias(c) for c in metrics]
    )
    return _kpi_finish(monthly, "month")


# ---- Chất lượng dữ liệu ----


def dq_monthly(
    silver: DataFrame, quarantine: DataFrame | None = None, checks: DataFrame | None = None
) -> DataFrame:
    """Tháng (theo partition = tháng của nguồn) × nguồn × cờ: số dòng, tổng dòng, tỷ lệ.
    Dòng quarantine (nếu có) tính vào tổng và có cờ `quarantine:<lý do>`."""
    month = F.make_date(F.col("year"), F.col("month"), F.lit(1)).alias("month")
    no_flags = F.array().cast("array<string>")
    flags = F.array_union(F.coalesce(F.col("dq_flags"), no_flags), F.array(F.lit("_total")))
    source = F.coalesce("source", F.lit("unknown")).alias("source")
    rows = silver.select(month, source, F.explode(flags).alias("flag"))
    if quarantine is not None:
        reason = F.concat(F.lit("quarantine:"), F.col("reject_reason"))
        rows = rows.unionByName(
            quarantine.select(
                month, source, F.explode(F.array(reason, F.lit("_total"))).alias("flag")
            )
        )
    counts = rows.groupBy("month", "source", "flag").agg(F.count("*").alias("rows"))
    totals = counts.where(F.col("flag") == "_total").select(
        "month", "source", F.col("rows").alias("total_rows")
    )
    result = (
        counts.where(F.col("flag") != "_total")
        .join(totals, ["month", "source"])
        .withColumn("share", ratio(F.col("rows"), F.col("total_rows"), 6))
    )
    if checks is None:
        return result
    # DC6 tính trên toàn tháng, không phải tỷ lệ của từng nguồn.
    monthly = checks.where(F.col("period").rlike(r"^\d{4}-\d{2}$")).withColumn(
        "month", F.to_date(F.concat("period", F.lit("-01")))
    )
    summary = monthly.groupBy("month").agg(
        F.count_if(F.col("status") == "warn").alias("month_warnings"),
        F.count_if(F.col("status") == "error").alias("month_errors"),
    )
    limits = monthly.where(F.col("metric").startswith("flag.")).select(
        "month",
        F.substring("metric", 6, 100).alias("flag"),
        F.col("value").alias("month_flag_rate"),
        F.col("limit").alias("flag_limit"),
        F.col("status").alias("month_flag_status"),
    )
    return result.join(summary, "month", "left").join(limits, ["month", "flag"], "left")


# ---- View hồ sơ trên lưới zone × giờ đầy đủ ----


def hourly_grid(silver: DataFrame, zones: DataFrame, start: datetime, end: datetime) -> DataFrame:
    """Mọi (zone, giờ) trong [start, end) với pickups/dropoffs (0 nếu không có chuyến)."""
    spark = silver.sparkSession
    lo, hi = ts(start), ts(end)
    hours = spark.range(1).select(
        F.explode(F.sequence(lo, hi - F.expr("INTERVAL 1 HOUR"), F.expr("INTERVAL 1 HOUR"))).alias(
            "window_start"
        )
    )
    grid = zones.select("zone_id").crossJoin(hours)
    pickup, dropoff = F.col("pickup_datetime"), F.col("dropoff_datetime")
    in_window = valid("demand") & (pickup >= lo) & (pickup < hi)
    pick = (
        silver.where(in_window)
        .groupBy(
            F.col("pu_location_id").alias("zone_id"),
            hour_start("pickup_datetime").alias("window_start"),
        )
        .agg(F.count("*").alias("pickups"))
    )
    drop_window = valid("demand") & (dropoff >= lo) & (dropoff < hi)
    drop = (
        silver.where(drop_window)
        .groupBy(
            F.col("do_location_id").alias("zone_id"),
            hour_start("dropoff_datetime").alias("window_start"),
        )
        .agg(F.count("*").alias("dropoffs"))
    )
    return (
        grid.join(pick, ["zone_id", "window_start"], "left")
        .join(drop, ["zone_id", "window_start"], "left")
        .fillna(0, ["pickups", "dropoffs"])
        .withColumn("day_of_week", F.weekday("window_start") + 1)
        .withColumn("hour", F.hour("window_start"))
        .withColumn("day_type", day_type(F.col("window_start")))
    )


def _with_zone(df: DataFrame, zones: DataFrame, start: datetime, end: datetime) -> DataFrame:
    return df.join(zones, "zone_id").withColumns(
        {
            "ref_start": ts(start),
            "ref_end": ts(end),
        }
    )


def zone_hour_baseline(
    grid: DataFrame, zones: DataFrame, start: datetime, end: datetime
) -> DataFrame:
    """zone × thứ × giờ: mean/stddev số pickup mỗi giờ (baseline z-score cho S3)."""
    out = grid.groupBy("zone_id", "day_of_week", "hour").agg(
        F.round(F.avg("pickups"), 4).alias("mean_pickups"),
        F.round(F.coalesce(F.stddev_samp("pickups"), F.lit(0.0)), 4).alias("std_pickups"),
        F.count("*").alias("n_hours"),
    )
    return _with_zone(out, zones, start, end)


def zone_profile_168h(
    grid: DataFrame, zones: DataFrame, start: datetime, end: datetime
) -> DataFrame:
    """zone × thứ × giờ: tỷ trọng pickup trong tuần của zone (tổng 168 ô = 1)."""
    cells = grid.groupBy("zone_id", "day_of_week", "hour").agg(F.sum("pickups").alias("pickups"))
    total = cells.groupBy("zone_id").agg(F.sum("pickups").alias("zone_total"))
    out = cells.join(total, "zone_id").withColumn(
        "share", F.coalesce(ratio(F.col("pickups"), F.col("zone_total"), 6), F.lit(0.0))
    )
    return _with_zone(out.drop("zone_total"), zones, start, end)


def zone_net_flow(grid: DataFrame, zones: DataFrame, start: datetime, end: datetime) -> DataFrame:
    """zone × giờ × loại ngày: pickup, dropoff TB mỗi giờ và dòng xe ròng (dropoff − pickup)."""
    out = grid.groupBy("zone_id", "hour", "day_type").agg(
        F.round(F.avg("pickups"), 4).alias("avg_pickups"),
        F.round(F.avg("dropoffs"), 4).alias("avg_dropoffs"),
        F.round(F.avg(F.col("dropoffs") - F.col("pickups")), 4).alias("avg_net_flow"),
        F.count("*").alias("n_hours"),
    )
    return _with_zone(out, zones, start, end)


def earnings_zone_hour(
    silver: DataFrame, zones: DataFrame, start: datetime, end: datetime
) -> DataFrame:
    """zone đón × giờ × loại ngày: (fare + tip) / phút có khách trên dòng is_valid_fare &
    is_valid_duration. Tip chỉ ghi nhận khi trả thẻ, nên kèm `earn_per_min_card` (chỉ chuyến thẻ)
    và `card_share` để đọc đúng."""
    lo, hi = ts(start), ts(end)
    rows = silver.where(
        valid("fare", "duration")
        & (F.col("pickup_datetime") >= lo)
        & (F.col("pickup_datetime") < hi)
        & (F.col("trip_duration_min") > 0)
    ).withColumn("earn", F.col("fare_amount") + F.coalesce(F.col("tip_amount"), F.lit(0.0)))
    card = F.col("tip_recorded")
    out = rows.groupBy(
        F.col("pu_location_id").alias("zone_id"),
        F.hour("pickup_datetime").alias("hour"),
        day_type(F.col("pickup_datetime")).alias("day_type"),
    ).agg(
        F.count("*").alias("trips"),
        ratio(F.sum("earn"), F.sum("trip_duration_min")).alias("earn_per_min"),
        ratio(sum_if(card, F.col("earn")), sum_if(card, F.col("trip_duration_min"))).alias(
            "earn_per_min_card"
        ),
        ratio(sum_if(card), F.count("*")).alias("card_share"),
        F.round(F.avg("earn"), 2).alias("avg_earn_per_trip"),
    )
    return _with_zone(out, zones, start, end)


# ---- Chạy job ----


def build_views(
    silver: DataFrame,
    zones: DataFrame,
    cutoff: datetime,
    weeks: int = DEFAULT_WEEKS,
    quarantine: DataFrame | None = None,
    ref: Reference | None = None,
    checks: DataFrame | None = None,
) -> dict[str, Callable[[], DataFrame]]:
    """{tên view: hàm sinh DataFrame}; chỉ dùng pickup < cutoff.

    dq_monthly lọc theo tháng nguồn < cutoff để tổng mỗi tháng khớp bronze. Có `ref` thì làm giàu
    (B5) `zone_hourly_demand` và `daily_kpi`."""
    before = silver.where(F.col("pickup_datetime") < ts(cutoff))
    start = cutoff - timedelta(weeks=weeks)
    # lùi 6 giờ để đếm cả dropoff trong cửa sổ của chuyến đón trước cửa sổ
    window = before.where(F.col("pickup_datetime") >= ts(start - timedelta(hours=6)))
    sums = kpi_sums(before).cache()
    grid = hourly_grid(window, zones, start, cutoff).cache()

    def month_before(df: DataFrame) -> DataFrame:
        return df.where(F.make_date("year", "month", F.lit(1)).cast("timestamp") < ts(cutoff))

    def enrich(df: DataFrame, how: Callable[[DataFrame, Reference], DataFrame]) -> DataFrame:
        return how(df, ref) if ref is not None else df

    dq_quarantine = month_before(quarantine) if quarantine is not None else None
    return {
        "zone_hourly_demand": lambda: enrich(zone_hourly_demand(before, zones), enrich_hourly),
        "od_daily": lambda: od_daily(before, zones),
        "daily_kpi": lambda: enrich(daily_kpi(sums), enrich_daily),
        "monthly_trend": lambda: monthly_trend(sums),
        "dq_monthly": lambda: dq_monthly(month_before(silver), dq_quarantine, checks),
        "zone_hour_baseline": lambda: zone_hour_baseline(grid, zones, start, cutoff),
        "zone_profile_168h": lambda: zone_profile_168h(grid, zones, start, cutoff),
        "zone_net_flow": lambda: zone_net_flow(grid, zones, start, cutoff),
        "earnings_zone_hour": lambda: earnings_zone_hour(window, zones, start, cutoff),
    }


# Cột sắp xếp khi ghi (lọc theo thời gian nhanh hơn)
SORT = {
    "zone_hourly_demand": ["window_start", "zone_id"],
    "od_daily": ["date", "pu_zone_id", "do_zone_id"],
    "daily_kpi": ["date"],
    "monthly_trend": ["month"],
    "dq_monthly": ["month", "source", "flag"],
}


def write_view(name: str, df: DataFrame) -> int:
    path = s3a(GOLD, name)
    sort = SORT.get(name, ["zone_id"])
    df.orderBy(*sort).write.mode("overwrite").option("compression", "zstd").parquet(path)
    return df.sparkSession.read.parquet(path).count()


def write_gold_manifest(data: dict) -> None:
    with object_store().open_output_stream(key(GOLD, "_manifest.json")) as handle:
        handle.write(json.dumps(data, indent=2).encode())


def read_gold_manifest() -> dict:
    with object_store().open_input_stream(key(GOLD, "_manifest.json")) as handle:
        return json.loads(handle.read())


def run(
    spark: SparkSession,
    run_id: str,
    cutoff: datetime,
    weeks: int,
    *,
    checks: DataFrame | None = None,
) -> dict:
    silver = spark.read.parquet(s3a(SILVER_TRIPS))
    quarantine = None
    if parquet_rows(object_store(), key(SILVER_QUARANTINE)):
        quarantine = spark.read.parquet(s3a(SILVER_QUARANTINE))
    zones = zone_lookup(spark).cache()
    views = build_views(
        silver, zones, cutoff, weeks, quarantine, load_reference(spark), checks=checks
    )
    manifest = {
        "run_id": run_id,
        "batch_cutoff": iso_ny(cutoff),
        "baseline_weeks": weeks,
        "started_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "rows": {},
        "durations_s": {},
    }
    for name, build in views.items():
        started = time.monotonic()
        manifest["rows"][name] = write_view(name, build())
        manifest["durations_s"][name] = round(time.monotonic() - started, 1)
        print(f"{name}: {manifest['rows'][name]:,} rows ({manifest['durations_s'][name]}s)")
    manifest["finished_at"] = datetime.now(UTC).isoformat(timespec="seconds")
    write_gold_manifest(manifest)
    return manifest


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", default=None)
    parser.add_argument(
        "--cutoff", default=SIM_START, help="batch_cutoff ISO-8601 (không offset = giờ New York)"
    )
    parser.add_argument("--weeks", type=int, default=DEFAULT_WEEKS, help="Cửa sổ view hồ sơ")
    args = parser.parse_args()
    spark = build_spark_session("b3-gold", extra_configs=JOB_CONFIGS)
    try:
        run(spark, args.run_id or default_run_id("b3"), parse_cutoff(args.cutoff), args.weeks)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
