"""Engine làm sạch (DC1): đọc rulebook YAML, sinh `dq_flags`, `is_valid_*`, `quarantine_reason`.

Chỉ dùng biểu thức theo từng dòng (không window, không join) nên chạy được cả batch lẫn streaming.
"""

from __future__ import annotations

from contextlib import contextmanager

from pyspark.errors import PySparkException
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from taxi.rules import Rule, Rulebook, load_rules

__all__ = ["Rule", "Rulebook", "clean_trips", "load_rules", "split_quarantine"]


@contextmanager
def _rule_context(rule: Rule):
    try:
        yield
    except PySparkException as exc:
        raise ValueError(f"{rule.id}: biểu thức Spark SQL không hợp lệ: {exc}") from exc


def _apply_set(df: DataFrame, rule: Rule, condition: Column) -> DataFrame:
    # Các cột trong cùng một quy tắc cùng đọc bản ghi trước khi sửa.
    updates = {}
    for name, sql in rule.set.items():
        if name not in df.columns:
            raise ValueError(f"{rule.id}.set: không có cột {name}")
        value = F.expr(sql).cast(df.schema[name].dataType)
        updates[name] = F.when(condition, value).otherwise(F.col(name))
    return df.withColumns(updates)


def clean_trips(df: DataFrame, rulebook: Rulebook | None = None) -> DataFrame:
    """Áp rulebook lên DataFrame đã có schema chuẩn + cột suy diễn (`add_derived`)."""
    rb = rulebook or load_rules()
    # 1) Sửa lỗi (fix) theo thứ tự khai báo
    for rule in (r for r in rb.rules if r.action == "fix"):
        with _rule_context(rule):
            df = _apply_set(df, rule, F.expr(rule.when))

    # 2) Tính cờ trên dữ liệu đã sửa, rồi mới áp phần `set` của cờ
    flag_rules = [r for r in rb.rules if r.action == "flag"]
    tmp = {r.id: f"__flag_{r.id}" for r in flag_rules}
    for rule in flag_rules:
        with _rule_context(rule):
            # CASE WHEN yêu cầu điều kiện boolean, NULL đi vào nhánh otherwise.
            matched = F.when(F.expr(rule.when), True).otherwise(False)
            df = df.withColumn(tmp[rule.id], matched)
    for rule in flag_rules:
        if rule.set:
            with _rule_context(rule):
                df = _apply_set(df, rule, F.col(tmp[rule.id]))

    new_flags = F.filter(
        F.array(*[F.when(F.col(tmp[r.id]), F.lit(r.id)) for r in flag_rules]),
        lambda x: x.isNotNull(),
    )
    if "dq_flags" in df.columns:
        new_flags = F.array_distinct(F.concat(F.coalesce("dq_flags", F.array()), new_flags))
    df = df.withColumn("dq_flags", new_flags.cast("array<string>")).drop(*tmp.values())

    # 3) Quarantine: lý do đầu tiên khớp
    df = df.withColumn("quarantine_reason", F.lit(None).cast("string"))
    for rule in reversed([r for r in rb.rules if r.action == "quarantine"]):
        with _rule_context(rule):
            reason = F.when(F.expr(rule.when), F.lit(rule.id)).otherwise(F.col("quarantine_reason"))
            df = df.withColumn("quarantine_reason", reason)

    # 4) Cột hợp lệ theo mục đích
    active = F.col("record_status").eqNullSafe("active") & F.col("quarantine_reason").isNull()
    for purpose in rb.purposes:
        bad = rb.flags_invalidating(purpose)
        hit = F.arrays_overlap(F.col("dq_flags"), F.array(*[F.lit(f) for f in bad]))
        df = df.withColumn(f"is_valid_{purpose}", active & ~F.coalesce(hit, F.lit(False)))
    return df.withColumn("dq_rule_version", F.lit(rb.version))


def for_ml(df: DataFrame) -> DataFrame:
    """Ẩn số khách bất hợp lý trên bản dùng cho ML, giữ nguyên dữ liệu Silver."""
    return df.withColumn(
        "passenger_count",
        F.when(~F.array_contains("dq_flags", "bad_passenger_count"), F.col("passenger_count")),
    )


def split_quarantine(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Tách (trips_clean, trips_quarantine) theo `quarantine_reason`."""
    clean = df.where(F.col("quarantine_reason").isNull()).drop("quarantine_reason")
    quarantine = df.where(F.col("quarantine_reason").isNotNull()).withColumnRenamed(
        "quarantine_reason", "reject_reason"
    )
    return clean, quarantine
