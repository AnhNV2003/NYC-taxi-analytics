"""Khử trùng & ghép cặp huỷ/hoàn tiền (DC3). Cần window nên chỉ dùng cho batch (B1)."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# Trùng chính xác: cùng hãng, giờ đón/trả, zone đón/trả, quãng đường, tiền
DUP_KEY = [
    "vendor_id",
    "pickup_datetime",
    "dropoff_datetime",
    "pu_location_id",
    "do_location_id",
    "trip_distance",
    "fare_amount",
    "total_amount",
]
# Cặp huỷ: cùng chuyến, fare đối dấu
PAIR_KEY = ["vendor_id", "pickup_datetime", "dropoff_datetime", "pu_location_id", "do_location_id"]


def _add_flag(flags, cond, name: str):
    return F.when(cond, F.concat(flags, F.array(F.lit(name)))).otherwise(flags)


def dedupe_historical(df: DataFrame) -> DataFrame:
    """Cờ `duplicate` cho bản thừa, `voided` cho cả hai dòng của cặp huỷ, cờ `negative_amount`
    cho dòng âm không có cặp. Không xoá dòng nào."""
    flags = F.coalesce(F.col("dq_flags"), F.array()) if "dq_flags" in df.columns else F.array()
    df = df.withColumn("dq_flags", flags.cast("array<string>"))

    w_dup = Window.partitionBy(*DUP_KEY).orderBy("trip_uid")
    df = df.withColumn("__dup", F.row_number().over(w_dup) > 1)

    abs_fare = F.abs(F.col("fare_amount"))
    sign = F.signum(F.col("fare_amount"))
    w_pair = Window.partitionBy(*PAIR_KEY, abs_fare, F.col("__dup"))
    w_rank = Window.partitionBy(*PAIR_KEY, abs_fare, F.col("__dup"), sign).orderBy("trip_uid")
    n_neg = F.sum((F.col("fare_amount") < 0).cast("int")).over(w_pair)
    n_pos = F.sum((F.col("fare_amount") > 0).cast("int")).over(w_pair)
    paired = (
        ~F.col("__dup")
        & (F.col("fare_amount") != 0)
        & (F.row_number().over(w_rank) <= F.least(n_neg, n_pos))
    )
    df = df.withColumn("__paired", F.coalesce(paired, F.lit(False)))

    return (
        df.withColumn(
            "record_status",
            F.when(F.col("__paired"), F.lit("voided")).otherwise(F.col("record_status")),
        )
        .withColumn("dq_flags", _add_flag(F.col("dq_flags"), F.col("__dup"), "duplicate"))
        .withColumn(
            "dq_flags",
            _add_flag(
                F.col("dq_flags"),
                (F.col("fare_amount") < 0) & ~F.col("__paired") & ~F.col("__dup"),
                "negative_amount",
            ),
        )
        .drop("__dup", "__paired")
    )


def latest_version(df: DataFrame) -> DataFrame:
    """Dữ liệu crawl: giữ bản có `record_version` lớn nhất cho mỗi `trip_uid` (C7)."""
    w = Window.partitionBy("trip_uid").orderBy(
        F.col("record_version").desc(), F.col("updated_at").desc_nulls_last()
    )
    return df.withColumn("__rn", F.row_number().over(w)).where("__rn = 1").drop("__rn")
