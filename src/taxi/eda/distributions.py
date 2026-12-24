"""E2: phân phối và ngưỡng phát hiện ngoại lệ theo tháng nguồn TLC."""

import argparse

from pyspark.sql import functions as F

from spark_session import build_spark_session
from taxi.columns import MONEY_COLUMNS
from taxi.schema import add_derived, read_trip_file
from taxi.storage import GOLD, s3a

MEASURES = (
    "trip_distance",
    "trip_duration_min",
    "avg_speed_mph",
    "passenger_count",
    *MONEY_COLUMNS,
)


def distributions(df, month):
    long = df.select(
        F.explode(
            F.array(
                *[
                    F.struct(
                        F.lit(name).alias("measure"), F.col(name).cast("double").alias("value")
                    )
                    for name in MEASURES
                ]
            )
        ).alias("p")
    ).select("p.*")
    value = F.col("value")
    labels = (
        F.when(value.isNull() | F.isnan(value), "missing")
        .when(value == 0, "zero")
        .otherwise(
            F.concat(
                F.when(value < 0, F.lit("-")).otherwise(F.lit("+")),
                F.floor(F.log2(F.abs(value))).cast("string"),
            )
        )
    )
    return (
        long.withColumn("log2_bucket", labels)
        .groupBy("measure", "log2_bucket")
        .count()
        .withColumn("month", F.lit(month))
    )


def business_rules():
    """Điều kiện khảo sát trên dữ liệu gốc, trước khi DC3 ghép cặp huỷ."""
    return {
        "trip_distance": "trip_distance <= 0 OR trip_distance > 100",
        "trip_duration_min": (
            "NOT (vendor_id <=> 7 AND trip_duration_min = 0) "
            "AND (trip_duration_min <= 1 OR trip_duration_min > 240)"
        ),
        "avg_speed_mph": "avg_speed_mph > 80",
        "passenger_count": "passenger_count = 0 OR passenger_count > 6",
        "fare_amount": "fare_amount <= 0 OR fare_amount > 1000",
        "total_amount": "total_amount <= 0",
        "tip_amount": (
            "tip_amount < 0 OR tip_amount > 500 OR (fare_amount > 0 AND tip_amount > fare_amount)"
        ),
        "tolls_amount": "tolls_amount > 200",
    }


def thresholds(df, month):
    """So sánh số dòng ngoài P0,1–P99,9, hàng rào Tukey và ngưỡng DC4."""
    values = {
        name: F.nanvl(F.col(name).cast("double"), F.lit(None).cast("double")) for name in MEASURES
    }
    stats = df.agg(
        F.count("*").alias("rows"),
        *[
            F.percentile_approx(x, [0.001, 0.25, 0.75, 0.999], 10000).alias(name)
            for name, x in values.items()
        ],
    ).first()
    if not stats.rows:
        raise ValueError(f"Không có dữ liệu tháng {month}")
    rules = business_rules()
    rows = []
    aggregates = []
    for name, x in values.items():
        p001, q1, q3, p999 = stats[name] or [None] * 4
        low = high = None
        if q1 is not None:
            margin = 1.5 * (q3 - q1)
            low, high = q1 - margin, q3 + margin
        rows.append((month, name, stats.rows, p001, q1, q3, p999, low, high, rules.get(name)))
        aggregates.extend(
            [
                F.count(x).alias(name),
                F.count_if(~x.between(p001, p999)).alias(name + "_pct"),
                F.count_if(~x.between(low, high)).alias(name + "_iqr"),
            ]
        )
        if name in rules:
            aggregates.append(F.count_if(x.isNotNull() & F.expr(rules[name])).alias(name + "_biz"))
    counts = df.agg(*aggregates).first().asDict()
    result = []
    for row in rows:
        name = row[1]
        result.append(
            (
                *row,
                counts[name],
                counts[name + "_pct"],
                counts[name + "_iqr"],
                counts.get(name + "_biz"),
            )
        )
    return df.sparkSession.createDataFrame(
        result,
        "month string, measure string, rows long, p001 double, q1 double, q3 double, p999 double, "
        "iqr_low double, iqr_high double, business_rule string, observed long, "
        "percentile_outliers long, iqr_outliers long, business_outliers long",
    )


def clusters(df, month):
    """Một chuyến có thể thuộc nhiều nhóm, giữ cực trị để truy vết."""
    groups = {
        "negative_fare": ("fare_amount", "fare_amount < 0"),
        "extreme_tip": ("tip_amount", "abs(tip_amount) >= 100000000"),
        "extreme_distance": ("trip_distance", "trip_distance >= 10000000"),
        "negative_duration": ("trip_duration_min", "trip_duration_min < 0"),
        "over_24h": ("trip_duration_min", "trip_duration_min > 1440"),
    }
    matches = [
        F.when(
            F.expr(condition),
            F.struct(F.lit(label).alias("cluster"), F.col(name).cast("double").alias("value")),
        )
        for label, (name, condition) in groups.items()
    ]
    return (
        df.select(
            "vendor_id", "trip_uid", F.explode(F.array_compact(F.array(*matches))).alias("item")
        )
        .groupBy("vendor_id", "item.cluster")
        .agg(
            F.count("*").alias("rows"),
            F.min("item.value").alias("minimum"),
            F.max("item.value").alias("maximum"),
            F.max_by("trip_uid", F.struct(F.abs("item.value"), "trip_uid")).alias(
                "example_trip_uid"
            ),
        )
        .withColumn("month", F.lit(month))
    )


def write_month(df, month, output):
    for folder, build in (
        ("distributions", distributions),
        ("thresholds", thresholds),
        ("error_clusters", clusters),
    ):
        build(df, month).coalesce(1).write.mode("overwrite").option("compression", "zstd").parquet(
            f"{output}/{folder}/period={month}"
        )


def main():
    from taxi.eda.profile import input_paths

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", default="2023-06")
    parser.add_argument("--end", default="2023-09")
    args = parser.parse_args()
    spark = build_spark_session("taxi-eda-distributions")
    try:
        for month, path in sorted(input_paths(args.start, args.end).items()):
            write_month(add_derived(read_trip_file(spark, path)), month, s3a(GOLD, "eda"))
            print(f"E2: {month}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
