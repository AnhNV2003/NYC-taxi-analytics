"""Schema chuẩn `trips_clean` (R1) và hàm đọc một file parquet TLC bất kỳ về schema đó."""

from __future__ import annotations

import re

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from taxi.columns import MONEY_COLUMNS, RAW_TO_CANONICAL

SOURCE_HISTORICAL = "tlc_historical"

# Kiểu chuẩn theo tên chuẩn (thứ tự = thứ tự cột trong schema).
CANONICAL_TYPES: dict[str, T.DataType] = {
    "vendor_id": T.IntegerType(),
    "pickup_datetime": T.TimestampType(),
    "dropoff_datetime": T.TimestampType(),
    "passenger_count": T.IntegerType(),
    "trip_distance": T.DoubleType(),
    "ratecode_id": T.IntegerType(),
    "store_and_fwd_flag": T.StringType(),
    "pu_location_id": T.IntegerType(),
    "do_location_id": T.IntegerType(),
    "payment_type": T.IntegerType(),
    **{c: T.DoubleType() for c in MONEY_COLUMNS},
    "request_source": T.StringType(),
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
    META_FIELDS + [T.StructField(name, dtype, True) for name, dtype in CANONICAL_TYPES.items()]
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


def trip_uid_col(period: Column, row: Column) -> Column:
    return F.concat(
        F.regexp_replace(period, "-", ""), F.lit("-"), F.lpad(row.cast("string"), 9, "0")
    )


def _map_col(column: Column, mapping: dict[int, str]) -> Column:
    expr = F.create_map(*[F.lit(x) for kv in mapping.items() for x in kv])
    return expr[column]


def conform(df: DataFrame, *extra: str) -> DataFrame:
    """Ép DataFrame có cột chuẩn (thiếu cột nào thì null) về đúng thứ tự và kiểu của BASE_SCHEMA."""
    cols = []
    for field in BASE_SCHEMA.fields:
        if field.name in df.columns:
            cols.append(F.col(field.name).cast(field.dataType).alias(field.name))
        else:
            cols.append(F.lit(None).cast(field.dataType).alias(field.name))
    return df.select(*cols, *extra)


def _local_time_flags(raw: DataFrame, lower: dict[str, str]) -> Column:
    """Phát hiện giờ bị bỏ qua hoặc lặp lại trước khi mất thông tin giờ gốc."""
    gap, overlap = F.lit(False), F.lit(False)
    for name in ("tpep_pickup_datetime", "tpep_dropoff_datetime"):
        actual = lower.get(name)
        if actual is None or not isinstance(raw.schema[actual].dataType, T.TimestampNTZType):
            continue
        local = F.col(actual)
        instant = local.cast("timestamp_ltz")
        # Mùa xuân: Spark đẩy giờ không tồn tại sang giờ kế tiếp.
        gap = gap | (instant.cast("timestamp_ntz") != local)
        # Mùa thu: Spark chọn lần đầu. Sau 1 giờ thực, đồng hồ lại chỉ cùng giờ.
        later = instant + F.expr("INTERVAL 1 HOUR")
        overlap = overlap | (later.cast("timestamp_ntz") == local)
    return F.array_compact(
        F.array(F.when(gap, F.lit("dst_gap")), F.when(overlap, F.lit("dst_overlap")))
    )


def read_trip_file(
    spark: SparkSession,
    path: str,
    source: str = SOURCE_HISTORICAL,
    *,
    with_time_flags: bool = False,
) -> DataFrame:
    """Đọc một file Parquet TLC về BASE_SCHEMA, thêm dq_flags cho B1 nếu bật with_time_flags."""
    raw = spark.read.parquet(path)
    lower = {c.lower(): c for c in raw.columns}
    period = period_of(path)
    cols = []
    cast_error = F.lit(False)
    for raw_name, name in RAW_TO_CANONICAL.items():
        dtype = CANONICAL_TYPES[name]
        actual = lower.get(raw_name.lower())
        # timestamp_ntz là giờ New York; session timezone = America/New_York nên cast giữ đúng giờ.
        src = F.lit(None) if actual is None else F.col(actual)
        value = src.try_cast(dtype) if with_time_flags else src.cast(dtype)
        if with_time_flags and actual is not None and raw.schema[actual].dataType != dtype:
            cast_error = cast_error | (src.isNotNull() & value.isNull())
        cols.append(value.alias(name))
    if with_time_flags:
        if spark.conf.get("spark.sql.session.timeZone") != "America/New_York":
            raise ValueError("DC2 yêu cầu spark.sql.session.timeZone = America/New_York")
        flags = _local_time_flags(raw, lower)
        cols.append(
            F.when(cast_error, F.array_append(flags, "cast_error"))
            .otherwise(flags)
            .alias("dq_flags")
        )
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
    return conform(df, "dq_flags") if with_time_flags else conform(df)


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
