"""E2–E5, bước 1: quét từng file TLC một lần, ghi các bảng tổng hợp nhỏ theo tháng.

Mỗi file đi qua đúng bước làm sạch của B1 (khử trùng + rulebook) nên `is_valid_*` giống silver,
nhưng phủ cả 2016-01 → 2026-09 (silver chỉ có phần lịch sử). Đầu ra
`gold/eda/<bảng>/period=YYYY-MM`; tháng đã có đủ bảng thì bỏ qua (trừ khi `--force`).
"""

from __future__ import annotations

import argparse
import time

import yaml
from pyarrow import fs
from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark_session import build_spark_session
from taxi.cleaning import DEFAULT_RULES_PATH, load_rules
from taxi.eda.profile import trip_files
from taxi.es import zones
from taxi.jobs.b1_silver import prepare
from taxi.jobs.common import JOB_CONFIGS
from taxi.schema import read_trip_file
from taxi.storage import GOLD, key, object_store, s3a

# Biến đo và mục đích dùng để chọn cột is_valid_* tương ứng
MEASURES = {
    "trip_distance": "duration",
    "trip_duration_min": "duration",
    "avg_speed_mph": "duration",
    "passenger_count": "demand",
    "fare_amount": "fare",
    "extra": "fare",
    "mta_tax": "fare",
    "tip_amount": "tip",
    "tolls_amount": "fare",
    "improvement_surcharge": "fare",
    "congestion_surcharge": "fare",
    "airport_fee": "fare",
    "cbd_congestion_fee": "fare",
    "total_amount": "fare",
}
# Số bin mỗi bậc 10 của histogram log
BINS_PER_DECADE = 10
SAMPLE_FRACTION = 0.005
SAMPLE_SEED = 2016
# Cụm lỗi của E2: điều kiện độc lập với rulebook để so sánh ngưỡng
CHECKS = {
    "fare_negative": "fare_amount < 0",
    "fare_zero": "fare_amount = 0",
    "fare_gt_1000": "fare_amount > 1000",
    "total_nonpositive": "total_amount <= 0",
    "tip_negative": "tip_amount < 0",
    "tip_gt_500": "tip_amount > 500",
    "tip_gt_fare_card": "payment_type = 1 AND fare_amount > 0 AND tip_amount > fare_amount",
    "tolls_gt_200": "tolls_amount > 200",
    "distance_zero": "trip_distance <= 0",
    "distance_gt_100": "trip_distance > 100",
    "distance_gt_1000": "trip_distance > 1000",
    "duration_negative": "trip_duration_min < 0",
    "duration_0_1": "trip_duration_min >= 0 AND trip_duration_min <= 1",
    "duration_gt_240": "trip_duration_min > 240",
    "duration_gt_1440": "trip_duration_min > 1440",
    "speed_gt_80": "avg_speed_mph > 80",
    "passengers_zero": "passenger_count = 0",
    "passengers_gt_6": "passenger_count > 6",
}
SAMPLE_COLUMNS = [
    "pickup_datetime",
    "vendor_id",
    "payment_type",
    "ratecode_id",
    "pu_location_id",
    "do_location_id",
    "pickup_hour",
    "day_of_week",
    *MEASURES,
    "is_valid_demand",
    "is_valid_fare",
    "is_valid_duration",
    "is_valid_tip",
    "dq_flags",
]
FARE_PERIOD_START = "2022-12-19"
AIRPORTS = (1, 132, 138)
TABLES = (
    "distributions",
    "dq_hits",
    "fare_ols",
    "total_check",
    "tips",
    "daily",
    "zone_hour",
    "od",
    "sample",
)


def trip_type(manhattan: list[int]) -> F.Column:
    """Loại chuyến theo khu vực đón/trả (dùng cho tip và sân bay)."""
    pu, do = F.col("pu_location_id"), F.col("do_location_id")
    return (
        F.when(pu.isin(264, 265) | do.isin(264, 265), "unknown")
        .when(pu.isin(*AIRPORTS), "from_airport")
        .when(do.isin(*AIRPORTS), "to_airport")
        .when(pu.isin(*manhattan) & do.isin(*manhattan), "manhattan")
        .when(pu.isin(*manhattan), "manhattan_to_outer")
        .otherwise("outer_pickup")
    )


def distributions(df: DataFrame) -> DataFrame:
    """Histogram log10 (10 bin mỗi bậc) có dấu, cho toàn bộ dòng và dòng hợp lệ theo mục đích."""
    long = df.select(
        F.explode(
            F.array(
                *[
                    F.struct(
                        F.lit(name).alias("measure"),
                        F.col(name).cast("double").alias("value"),
                        F.col(f"is_valid_{purpose}").alias("valid"),
                    )
                    for name, purpose in MEASURES.items()
                ]
            )
        ).alias("m")
    ).select("m.*")
    value = F.col("value")
    missing = value.isNull() | F.isnan(value)
    sign = F.when(missing, None).otherwise(F.signum(value).cast("int"))
    bucket = F.when(value != 0, F.floor(F.log10(F.abs(value)) * BINS_PER_DECADE).cast("int"))
    counted = (
        long.withColumn("sign", sign)
        .withColumn("bin", F.when(~missing, bucket))
        .groupBy("measure", "sign", "bin")
        .agg(
            F.count("*").alias("n_all"),
            F.count_if("valid").alias("n_valid"),
            F.min("value").alias("min"),
            F.max("value").alias("max"),
        )
    )
    lower = F.pow(F.lit(10.0), F.col("bin") / BINS_PER_DECADE)
    upper = F.pow(F.lit(10.0), (F.col("bin") + 1) / BINS_PER_DECADE)
    # Biên có dấu: với số âm, cận dưới là -upper
    return counted.withColumn(
        "lower", F.when(F.col("sign") > 0, lower).when(F.col("sign") < 0, -upper).otherwise(0.0)
    ).withColumn(
        "upper", F.when(F.col("sign") > 0, upper).when(F.col("sign") < 0, -lower).otherwise(0.0)
    )


def dq_hits(df: DataFrame) -> DataFrame:
    """Số dòng chạm từng cờ của rulebook và từng điều kiện lỗi của E2, theo hãng."""
    rules = df.select("vendor_id", F.explode("dq_flags").alias("name")).withColumn(
        "kind", F.lit("rule")
    )
    rules = rules.groupBy("vendor_id", "kind", "name").count()
    checks = df.groupBy("vendor_id").agg(
        F.count("*").alias("rows"),
        F.count_if(F.col("quarantine_reason").isNotNull()).alias("quarantine"),
        *[F.count_if(F.expr(cond)).alias(name) for name, cond in CHECKS.items()],
    )
    names = ["rows", "quarantine", *CHECKS]
    checks = checks.select(
        "vendor_id",
        F.explode(
            F.array(*[F.struct(F.lit(n).alias("name"), F.col(n).alias("count")) for n in names])
        ).alias("c"),
    ).select("vendor_id", F.lit("check").alias("kind"), "c.name", "c.count")
    return rules.unionByName(checks)


def fare_ols(df: DataFrame) -> DataFrame:
    """Thống kê đủ để giải OLS fare ~ dặm + phút theo RatecodeID × hãng × giai đoạn cước."""
    ok = df.where(
        "is_valid_fare AND is_valid_duration AND trip_distance > 0 AND trip_duration_min > 0"
    )
    period = F.when(
        F.col("pickup_datetime") >= F.lit(FARE_PERIOD_START).cast("timestamp"), "post_2022_12"
    ).otherwise("pre_2022_12")
    x1, x2, y = F.col("trip_distance"), F.col("trip_duration_min"), F.col("fare_amount")
    return (
        ok.withColumn("fare_period", period)
        .groupBy("fare_period", "ratecode_id", "vendor_id")
        .agg(
            F.count("*").alias("n"),
            F.sum(x1).alias("s_x1"),
            F.sum(x2).alias("s_x2"),
            F.sum(y).alias("s_y"),
            F.sum(x1 * x1).alias("s_x1x1"),
            F.sum(x2 * x2).alias("s_x2x2"),
            F.sum(x1 * x2).alias("s_x1x2"),
            F.sum(x1 * y).alias("s_x1y"),
            F.sum(x2 * y).alias("s_x2y"),
            F.sum(y * y).alias("s_yy"),
        )
    )


def total_check(df: DataFrame, rules_macro: str) -> DataFrame:
    """total so với tổng các thành phần: khớp đúng, khớp sau khi bỏ phí gộp, lệch."""
    diff = F.col("total_amount") - F.expr(rules_macro)
    return (
        df.where("quarantine_reason IS NULL AND record_status = 'active'")
        .withColumn("diff", diff)
        .groupBy("vendor_id", "payment_type")
        .agg(
            F.count("*").alias("n"),
            F.count_if(F.abs("diff") <= 0.05).alias("n_exact"),
            F.count_if(F.array_contains("dq_flags", "inconsistent_total")).alias("n_flagged"),
            F.count_if(F.col("diff") > 0.05).alias("n_total_above"),
            F.count_if(F.col("diff") < -0.05).alias("n_total_below"),
            F.sum("diff").alias("s_diff"),
            F.sum(F.abs("diff")).alias("s_abs_diff"),
        )
    )


def tips(df: DataFrame, manhattan: list[int]) -> DataFrame:
    """Tip theo cách thanh toán × loại chuyến × hãng (trên dòng fare hợp lệ)."""
    return (
        df.where("is_valid_fare AND fare_amount > 0")
        .withColumn("trip_type", trip_type(manhattan))
        .groupBy("payment_type", "trip_type", "vendor_id")
        .agg(
            F.count("*").alias("n"),
            F.count_if(F.col("tip_amount") == 0).alias("n_zero_tip"),
            F.sum("tip_amount").alias("s_tip"),
            F.sum("fare_amount").alias("s_fare"),
            F.sum("total_amount").alias("s_total"),
            F.sum(F.col("tip_amount") / F.col("fare_amount")).alias("s_tip_rate"),
        )
    )


def in_period(df: DataFrame, column: str = "pickup_datetime") -> DataFrame:
    return df.where(F.date_format(column, "yyyy-MM") == F.col("source_period"))


def daily(df: DataFrame) -> DataFrame:
    """KPI theo ngày đón (giờ New York), chỉ chuyến có pickup trong tháng của file."""
    fare, dur = F.col("is_valid_fare"), F.col("is_valid_duration")
    return (
        in_period(df)
        .groupBy("pickup_date")
        .agg(
            F.count_if("is_valid_demand").alias("trips"),
            F.count("*").alias("rows"),
            F.count_if(fare).alias("n_fare"),
            F.sum(F.when(fare, F.col("total_amount"))).alias("revenue"),
            F.sum(F.when(fare, F.col("fare_amount"))).alias("fare_sum"),
            F.count_if(dur).alias("n_duration"),
            F.sum(F.when(dur, F.col("trip_distance"))).alias("miles"),
            F.sum(F.when(dur, F.col("trip_duration_min"))).alias("minutes"),
            F.count_if(F.expr("is_valid_demand AND payment_type = 1")).alias("card_trips"),
            F.count_if(F.expr("is_valid_demand AND payment_type = 0")).alias(
                "unknown_payment_trips"
            ),
            F.count_if(F.col("is_valid_demand") & F.col("pu_location_id").isin(*AIRPORTS)).alias(
                "airport_pickups"
            ),
        )
    )


def zone_hour(df: DataFrame) -> DataFrame:
    """Số chuyến đón (theo giờ đón) và trả (theo giờ trả) theo zone × giờ, chuyến hợp lệ."""
    ok = df.where("is_valid_demand")
    pick = (
        in_period(ok)
        .groupBy(
            F.date_trunc("hour", "pickup_datetime").alias("hour_start"),
            F.col("pu_location_id").alias("zone_id"),
        )
        .agg(F.count("*").alias("pickups"))
    )
    drop = (
        in_period(ok, "dropoff_datetime")
        .groupBy(
            F.date_trunc("hour", "dropoff_datetime").alias("hour_start"),
            F.col("do_location_id").alias("zone_id"),
        )
        .agg(F.count("*").alias("dropoffs"))
    )
    return pick.join(drop, ["hour_start", "zone_id"], "full").fillna(0)


def od(df: DataFrame) -> DataFrame:
    """Ma trận OD theo tháng: số chuyến, fare và thời lượng của chuyến hợp lệ."""
    fare, dur = F.col("is_valid_fare"), F.col("is_valid_duration")
    return (
        in_period(df.where("is_valid_demand"))
        .groupBy("pu_location_id", "do_location_id")
        .agg(
            F.count("*").alias("trips"),
            F.count_if(fare).alias("n_fare"),
            F.sum(F.when(fare, F.col("fare_amount"))).alias("fare_sum"),
            F.sum(F.when(fare, F.col("total_amount"))).alias("revenue"),
            F.count_if(dur).alias("n_duration"),
            F.sum(F.when(dur, F.col("trip_duration_min"))).alias("minutes"),
            F.sum(F.when(dur, F.col("trip_distance"))).alias("miles"),
        )
    )


def build_tables(frame: DataFrame, manhattan: list[int], parts: str) -> dict[str, DataFrame]:
    return {
        "distributions": distributions(frame),
        "dq_hits": dq_hits(frame),
        "fare_ols": fare_ols(frame),
        "total_check": total_check(frame, parts),
        "tips": tips(frame, manhattan),
        "daily": daily(frame),
        "zone_hour": zone_hour(frame),
        "od": od(frame),
        "sample": frame.sample(fraction=SAMPLE_FRACTION, seed=SAMPLE_SEED).select(*SAMPLE_COLUMNS),
    }


def done(store: fs.S3FileSystem, period: str) -> bool:
    paths = [key(GOLD, "eda", t, f"period={period}") for t in TABLES]
    return all(i.type == fs.FileType.Directory for i in store.get_file_info(paths))


def parts_macro() -> str:
    """Biểu thức tổng thành phần `$parts` của rulebook."""
    data = yaml.safe_load(DEFAULT_RULES_PATH.read_text(encoding="utf-8"))
    return " ".join(data["macros"]["parts"].split())


def run(spark, start: str, end: str, force: bool) -> None:
    rules = load_rules()
    parts = parts_macro()
    manhattan = [z for z, (borough, _) in zones().items() if borough == "Manhattan"]
    store = object_store()
    for period, path in sorted(trip_files(start, end).items()):
        if not force and done(store, period):
            print(f"{period}: đã có, bỏ qua", flush=True)
            continue
        began = time.time()
        frame = prepare(read_trip_file(spark, path), rules).persist(StorageLevel.DISK_ONLY)
        try:
            for name, table in build_tables(frame, manhattan, parts).items():
                table.coalesce(1).write.mode("overwrite").parquet(
                    s3a(GOLD, "eda", name, f"period={period}")
                )
        finally:
            frame.unpersist()
        print(f"{period}: xong ({time.time() - began:.0f}s)", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", default="2016-01")
    parser.add_argument("--end", default="2026-12")
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    configs = {**JOB_CONFIGS, "spark.sql.shuffle.partitions": "32"}
    spark = build_spark_session("taxi-eda-scan", extra_configs=configs)
    try:
        run(spark, args.start, args.end, args.force)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
