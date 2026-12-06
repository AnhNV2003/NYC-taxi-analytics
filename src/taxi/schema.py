"""Schema chuẩn `trips_clean` (R1) và hàm đọc một file parquet TLC bất kỳ về schema đó."""

from __future__ import annotations

import re

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

SOURCE_HISTORICAL = "tlc_historical"

# Cột gốc TLC -> (tên chuẩn, kiểu chuẩn). `Airport_fee` (từ 2023-02) gộp vào `airport_fee`.
RAW_COLUMNS: dict[str, tuple[str, T.DataType]] = {
    "VendorID": ("vendor_id", T.IntegerType()),
    "tpep_pickup_datetime": ("pickup_datetime", T.TimestampType()),
    "tpep_dropoff_datetime": ("dropoff_datetime", T.TimestampType()),
    "passenger_count": ("passenger_count", T.IntegerType()),
    "trip_distance": ("trip_distance", T.DoubleType()),
    "RatecodeID": ("ratecode_id", T.IntegerType()),
    "store_and_fwd_flag": ("store_and_fwd_flag", T.StringType()),
    "PULocationID": ("pu_location_id", T.IntegerType()),
    "DOLocationID": ("do_location_id", T.IntegerType()),
    "payment_type": ("payment_type", T.IntegerType()),
    "fare_amount": ("fare_amount", T.DoubleType()),
    "extra": ("extra", T.DoubleType()),
    "mta_tax": ("mta_tax", T.DoubleType()),
    "tip_amount": ("tip_amount", T.DoubleType()),
    "tolls_amount": ("tolls_amount", T.DoubleType()),
    "improvement_surcharge": ("improvement_surcharge", T.DoubleType()),
    "total_amount": ("total_amount", T.DoubleType()),
    "congestion_surcharge": ("congestion_surcharge", T.DoubleType()),
    "airport_fee": ("airport_fee", T.DoubleType()),
    "cbd_congestion_fee": ("cbd_congestion_fee", T.DoubleType()),
    "request_source": ("request_source", T.StringType()),
}

# Cột lineage / phiên bản, có cho mọi nguồn (lịch sử và crawl).
META_FIELDS: list[T.StructField] = [
    T.StructField("trip_uid", T.StringType(), True),
    T.StructField("source", T.StringType(), True),
    T.StructField("record_version", T.IntegerType(), True),
    T.StructField("record_status", T.StringType(), True),
    T.StructField("updated_at", T.TimestampType(), True),
    T.StructField("ingested_at", T.TimestampType(), True),
    T.StructField("source_file", T.StringType(), True),
    T.StructField("source_row", T.LongType(), True),
    T.StructField("source_period", T.StringType(), True),
]

BASE_SCHEMA = T.StructType(
    META_FIELDS + [T.StructField(name, dtype, True) for name, dtype in RAW_COLUMNS.values()]
)
BASE_COLUMNS = [f.name for f in BASE_SCHEMA.fields]

# Cột suy diễn do `add_derived` thêm vào.
DERIVED_COLUMNS = [
    "vendor_name",
    "payment_type_name",
    "ratecode_name",
    "trip_duration_min",
    "avg_speed_mph",
    "tip_recorded",
    "pickup_date",
    "pickup_hour",
    "day_of_week",
    "year",
    "month",
]

VENDOR_NAMES = {
    1: "CMT",
    2: "Curb",
    3: "UNDOCUMENTED_3",
    4: "UNDOCUMENTED_4",
    5: "UNDOCUMENTED_5",
    6: "Myle",
    7: "Helix",
}
PAYMENT_NAMES = {
    0: "unknown_flex",
    1: "credit_card",
    2: "cash",
    3: "no_charge",
    4: "dispute",
    5: "unknown",
    6: "voided",
}
RATECODE_NAMES = {
    1: "standard",
    2: "jfk",
    3: "newark",
    4: "nassau_westchester",
    5: "negotiated",
    6: "group_ride",
    99: "unknown",
}

_PERIOD_RE = re.compile(r"(\d{4})-(\d{2})")


def period_of(path: str) -> str:
    """Lấy `YYYY-MM` từ tên file TLC, ví dụ `yellow_tripdata_2023-09.parquet`."""
    match = _PERIOD_RE.search(path.rsplit("/", 1)[-1])
    if not match:
        raise ValueError(f"Không đọc được tháng từ tên file: {path}")
    return f"{match.group(1)}-{match.group(2)}"


def make_trip_uid(period: str, row: int) -> str:
    """`trip_uid` = tháng của file + vị trí dòng (0-based); simulator dùng cùng công thức."""
    return f"{period.replace('-', '')}-{row:09d}"


def trip_uid_col(period: Column, row: Column) -> Column:
    return F.concat(
        F.regexp_replace(period, "-", ""), F.lit("-"), F.lpad(row.cast("string"), 9, "0")
    )


def _map_col(column: Column, mapping: dict[int, str]) -> Column:
    expr = F.create_map(*[F.lit(x) for kv in mapping.items() for x in kv])
    return expr[column]


def conform(df: DataFrame) -> DataFrame:
    """Ép DataFrame có cột chuẩn (thiếu cột nào thì null) về đúng thứ tự và kiểu của BASE_SCHEMA."""
    cols = []
    for field in BASE_SCHEMA.fields:
        if field.name in df.columns:
            cols.append(F.col(field.name).cast(field.dataType).alias(field.name))
        else:
            cols.append(F.lit(None).cast(field.dataType).alias(field.name))
    return df.select(*cols)


def read_trip_file(spark: SparkSession, path: str, source: str = SOURCE_HISTORICAL) -> DataFrame:
    """Đọc **một** file parquet TLC (bất kỳ phiên bản schema nào) và trả về BASE_SCHEMA."""
    raw = spark.read.parquet(path)
    lower = {c.lower(): c for c in raw.columns}
    period = period_of(path)
    cols = []
    for raw_name, (name, dtype) in RAW_COLUMNS.items():
        actual = lower.get(raw_name.lower())
        # timestamp_ntz là giờ New York; session timezone = America/New_York nên cast giữ đúng giờ.
        src = F.lit(None) if actual is None else F.col(actual)
        cols.append(src.cast(dtype).alias(name))
    row = F.col("_metadata.row_index")
    df = raw.select(
        *cols,
        F.col("_metadata.file_path").alias("source_file"),
        row.alias("source_row"),
    )
    df = (
        df.withColumn("source_period", F.lit(period))
        .withColumn("trip_uid", trip_uid_col(F.col("source_period"), F.col("source_row")))
        .withColumn("source", F.lit(source))
        .withColumn("record_version", F.lit(1))
        .withColumn("record_status", F.lit("active"))
        .withColumn("updated_at", F.lit(None).cast("timestamp"))
        .withColumn("ingested_at", F.current_timestamp())
    )
    return conform(df)


def add_derived(df: DataFrame) -> DataFrame:
    """Thêm tên mã và các cột suy diễn (thời lượng, tốc độ, lịch)."""
    pickup, dropoff = F.col("pickup_datetime"), F.col("dropoff_datetime")
    duration = (F.unix_timestamp(dropoff) - F.unix_timestamp(pickup)) / 60.0
    vendor = F.coalesce(
        _map_col(F.col("vendor_id"), VENDOR_NAMES),
        F.concat(F.lit("UNDOCUMENTED_"), F.col("vendor_id").cast("string")),
    )
    return (
        df.withColumn("vendor_name", vendor)
        .withColumn(
            "payment_type_name",
            F.coalesce(_map_col(F.col("payment_type"), PAYMENT_NAMES), F.lit("unknown")),
        )
        .withColumn(
            "ratecode_name",
            F.coalesce(_map_col(F.col("ratecode_id"), RATECODE_NAMES), F.lit("unknown")),
        )
        .withColumn("trip_duration_min", F.round(duration, 3))
        .withColumn(
            "avg_speed_mph",
            F.when(duration > 0, F.round(F.col("trip_distance") / (duration / 60.0), 3)),
        )
        .withColumn("tip_recorded", F.coalesce(F.col("payment_type") == 1, F.lit(False)))
        .withColumn("pickup_date", F.to_date(pickup))
        .withColumn("pickup_hour", F.hour(pickup))
        # 1 = thứ Hai ... 7 = Chủ nhật
        .withColumn("day_of_week", F.weekday(pickup) + 1)
        .withColumn("year", F.year(pickup))
        .withColumn("month", F.month(pickup))
    )
