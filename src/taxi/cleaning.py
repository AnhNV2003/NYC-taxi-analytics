"""Engine làm sạch (DC1): đọc rulebook YAML, sinh `dq_flags`, `is_valid_*`, `quarantine_reason`.

Chỉ dùng biểu thức theo từng dòng (không window, không join) nên chạy được cả batch lẫn streaming.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import yaml
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from project_config import PROJECT_ROOT

DEFAULT_RULES_PATH = PROJECT_ROOT / "conf" / "cleaning_rules.yaml"
ACTIONS = {"fix", "flag", "quarantine"}


@dataclass(frozen=True)
class Rule:
    id: str
    action: str
    when: str
    set: dict[str, str] = field(default_factory=dict)
    invalidates: tuple[str, ...] = ()


@dataclass(frozen=True)
class Rulebook:
    version: str
    purposes: tuple[str, ...]
    rules: tuple[Rule, ...]
    external_flags: dict[str, tuple[str, ...]]

    def flags_invalidating(self, purpose: str) -> list[str]:
        flags = [r.id for r in self.rules if r.action == "flag" and purpose in r.invalidates]
        flags += [f for f, ps in self.external_flags.items() if purpose in ps]
        return flags


def load_rules(path: str | Path = DEFAULT_RULES_PATH) -> Rulebook:
    data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    purposes = tuple(data["purposes"])
    macros = {k: " ".join(v.split()) for k, v in (data.get("macros") or {}).items()}

    def expand(text: str) -> str:
        text = " ".join(text.split())
        for name, body in macros.items():
            text = text.replace(f"${name}", body)
        return text

    rules = []
    for raw in data["rules"]:
        rule = Rule(
            id=raw["id"],
            action=raw["action"],
            when=expand(raw["when"]),
            set={k: " ".join(v.split()) for k, v in (raw.get("set") or {}).items()},
            invalidates=tuple(raw.get("invalidates") or ()),
        )
        if rule.action not in ACTIONS:
            raise ValueError(f"{rule.id}: action không hợp lệ {rule.action}")
        if unknown := set(rule.invalidates) - set(purposes):
            raise ValueError(f"{rule.id}: mục đích không tồn tại {unknown}")
        rules.append(rule)
    if len({r.id for r in rules}) != len(rules):
        raise ValueError("Trùng id quy tắc")
    external = {k: tuple(v) for k, v in (data.get("external_flags") or {}).items()}
    return Rulebook(str(data["version"]), purposes, tuple(rules), external)


def _cond(rule: Rule) -> Column:
    # NULL trong điều kiện coi như không vi phạm
    return F.coalesce(F.expr(rule.when), F.lit(False))


def clean_trips(df: DataFrame, rulebook: Rulebook | None = None) -> DataFrame:
    """Áp rulebook lên DataFrame đã có schema chuẩn + cột suy diễn (`add_derived`)."""
    rb = rulebook or load_rules()
    # 1) Sửa lỗi (fix) theo thứ tự khai báo
    for rule in (r for r in rb.rules if r.action == "fix"):
        for column, expr in rule.set.items():
            df = df.withColumn(column, F.expr(expr))

    # 2) Tính cờ trên dữ liệu đã sửa, rồi mới áp phần `set` của cờ
    flag_rules = [r for r in rb.rules if r.action == "flag"]
    tmp = {r.id: f"__flag_{r.id}" for r in flag_rules}
    for rule in flag_rules:
        df = df.withColumn(tmp[rule.id], _cond(rule))
    for rule in flag_rules:
        for column, expr in rule.set.items():
            df = df.withColumn(
                column, F.when(F.col(tmp[rule.id]), F.expr(expr)).otherwise(F.col(column))
            )

    new_flags = F.filter(
        F.array(*[F.when(F.col(tmp[r.id]), F.lit(r.id)) for r in flag_rules]),
        lambda x: x.isNotNull(),
    )
    if "dq_flags" in df.columns:
        new_flags = F.array_distinct(F.concat(F.coalesce("dq_flags", F.array()), new_flags))
    df = df.withColumn("dq_flags", new_flags.cast("array<string>")).drop(*tmp.values())

    # 3) Quarantine: lý do đầu tiên khớp
    reason = F.lit(None).cast("string")
    for rule in reversed([r for r in rb.rules if r.action == "quarantine"]):
        reason = F.when(_cond(rule), F.lit(rule.id)).otherwise(reason)
    df = df.withColumn("quarantine_reason", reason)

    # 4) Cột hợp lệ theo mục đích
    active = (F.col("record_status") == "active") & F.col("quarantine_reason").isNull()
    for purpose in rb.purposes:
        bad = rb.flags_invalidating(purpose)
        hit = F.arrays_overlap(F.col("dq_flags"), F.array(*[F.lit(f) for f in bad]))
        df = df.withColumn(f"is_valid_{purpose}", active & ~F.coalesce(hit, F.lit(False)))
    return df.withColumn("dq_rule_version", F.lit(rb.version))


def split_quarantine(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Tách (trips_clean, trips_quarantine) theo `quarantine_reason`."""
    clean = df.where(F.col("quarantine_reason").isNull()).drop("quarantine_reason")
    quarantine = df.where(F.col("quarantine_reason").isNotNull()).withColumnRenamed(
        "quarantine_reason", "reject_reason"
    )
    return clean, quarantine
