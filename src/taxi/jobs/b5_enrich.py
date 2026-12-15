"""B5: làm giàu gold view bằng thuộc tính zone (X2), thời tiết theo giờ và ngày lễ Mỹ (X1).

Đọc `reference/` trên object store (do X1, X2 ghi) và zone lookup của TLC. B3 gọi `enrich_hourly`
cho `zone_hourly_demand` và `enrich_daily` cho `daily_kpi`; các view khác giữ nguyên. Feature ML
(`taxi.ml.features`) đọc cùng các bảng `reference/` này qua `taxi.ml.data.reference` để train và
chấm điểm real-time dùng chung một code.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from project_config import DEFAULT_ZONE_LOOKUP_PATH
from taxi.storage import REFERENCE, s3a

WEATHER = ["temperature_2m", "precipitation", "rain", "snowfall", "wind_speed_10m", "weather_code"]


@dataclass(frozen=True)
class Reference:
    weather: DataFrame  # time (giờ New York, timestamp_ntz) + WEATHER
    holidays: DataFrame  # date, holiday, is_observed (có thể nhiều dòng một ngày)
    zones: DataFrame  # zone_id, service_zone, zone_lat, zone_lon


def load_reference(
    spark: SparkSession, zone_lookup_path: str = DEFAULT_ZONE_LOOKUP_PATH
) -> Reference:
    lookup = spark.read.option("header", True).csv(zone_lookup_path)
    centroids = spark.read.option("header", True).csv(s3a(REFERENCE, "taxi_zone_centroids.csv"))
    zones = lookup.select(F.col("LocationID").cast("int").alias("zone_id"), "service_zone").join(
        centroids.select(
            F.col("LocationID").cast("int").alias("zone_id"),
            F.col("lat").cast("double").alias("zone_lat"),
            F.col("lon").cast("double").alias("zone_lon"),
        ),
        "zone_id",
        "left",
    )
    return Reference(
        weather=spark.read.parquet(s3a(REFERENCE, "weather_hourly")),
        holidays=spark.read.parquet(s3a(REFERENCE, "holidays")),
        zones=zones,
    )


def holiday_by_date(holidays: DataFrame) -> DataFrame:
    """Một dòng mỗi ngày: tên lễ (gộp nếu trùng ngày), is_holiday = true. Ngày nghỉ bù cũng là lễ,
    giống `taxi.ml.data.reference`."""
    return holidays.groupBy(F.col("date").cast("date").alias("date")).agg(
        F.concat_ws(", ", F.sort_array(F.collect_set("holiday"))).alias("holiday"),
        F.lit(True).alias("is_holiday"),
    )


def _with_holiday(df: DataFrame, day: Column, ref: Reference) -> DataFrame:
    days = holiday_by_date(ref.holidays).withColumnRenamed("date", "_hday")
    out = df.join(F.broadcast(days), day == F.col("_hday"), "left").drop("_hday")
    return out.withColumn("is_holiday", F.coalesce("is_holiday", F.lit(False)))


def enrich_hourly(df: DataFrame, ref: Reference) -> DataFrame:
    """View zone × giờ (`zone_id`, `window_start`) + service_zone, tâm zone, thời tiết giờ đó
    (khớp theo giờ đồng hồ New York) và ngày lễ."""
    local = F.col("window_start").cast("timestamp_ntz")
    weather = ref.weather.select(F.col("time").cast("timestamp_ntz").alias("_hour"), *WEATHER)
    out = df.join(F.broadcast(ref.zones), "zone_id", "left")
    out = out.join(F.broadcast(weather), local == F.col("_hour"), "left").drop("_hour")
    out = _with_holiday(out, F.to_date(local), ref)
    return out.select(
        *df.columns, "service_zone", "zone_lat", "zone_lon", *WEATHER, "holiday", "is_holiday"
    )


def enrich_daily(df: DataFrame, ref: Reference) -> DataFrame:
    """View theo ngày (`date`) + ngày lễ và tóm tắt thời tiết trong ngày."""
    daily = ref.weather.groupBy(F.to_date("time").alias("_day")).agg(
        F.round(F.avg("temperature_2m"), 2).alias("temperature_mean"),
        F.round(F.sum("precipitation"), 2).alias("precipitation_sum"),
        F.round(F.sum("snowfall"), 2).alias("snowfall_sum"),
        F.round(F.max("wind_speed_10m"), 2).alias("wind_speed_max"),
    )
    out = df.join(daily, F.col("date") == F.col("_day"), "left").drop("_day")
    out = _with_holiday(out, F.col("date"), ref)
    extra = ["temperature_mean", "precipitation_sum", "snowfall_sum", "wind_speed_max"]
    return out.select(*df.columns, *extra, "holiday", "is_holiday")
