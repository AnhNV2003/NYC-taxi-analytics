"""DC6 + B2: cổng kiểm tra chất lượng silver và báo cáo DQ theo tháng x nguồn.

Profile mỗi (tháng, nguồn) của silver: số dòng, tỉ lệ từng cờ, tỉ lệ null cột bắt buộc,
histogram biến chính (cache ở `silver/_dq/`, tháng lịch sử chỉ tính lại khi B1 ghi lại tháng đó).
So với ngưỡng trong `conf/dq_gates.yaml` -> mức ok / warn / error. Ghi `gold/dq_report` + ES
`dq-checks`; có lỗi mức error thì ném ngoại lệ để DAG dừng, view cũ vẫn phục vụ.

Chạy: `python -m taxi.jobs.dc6_gates --run-id <id>` (`--profile-only` để chỉ cập nhật profile).
"""

from __future__ import annotations

import argparse
import json
import math
from datetime import UTC, datetime

import pyarrow as pa
import pyarrow.parquet as pq
import yaml
from pyarrow import fs
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from project_config import PROJECT_ROOT, SIM_START
from spark_session import build_spark_session
from taxi import es as esu
from taxi.jobs import b1_silver as b1
from taxi.storage import GOLD, SILVER_TRIPS, key, object_store, s3a

KEYS = ["year", "month", "source"]
PROFILE_DIR = "silver/_dq"
MANIFEST_DIR = "silver/_manifest"
DEFAULT_RULES = PROJECT_ROOT / "conf" / "dq_gates.yaml"
LEVELS = {"ok": 0, "warn": 1, "error": 2}


def load_rules(path=DEFAULT_RULES) -> dict:
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


# ---- profile (Spark)


def _bin(col: str, edges: list[float]):
    # chỉ số bin = số mốc <= giá trị; null giữ null
    value = F.col(col)
    expr = sum(F.when(value >= e, 1).otherwise(0) for e in edges)
    return F.when(value.isNull(), None).otherwise(expr)


def profile(silver: DataFrame, rules: dict) -> dict[tuple[str, str], dict]:
    """(tháng, nguồn) -> {rows, flags{cờ: số dòng}, nulls{cột: số dòng}, hist{biến: [đếm]}}."""
    required = rules["required_columns"]
    hist = rules["histograms"]
    base = silver.groupBy(KEYS).agg(
        F.count("*").alias("rows"),
        *[F.sum(F.col(c).isNull().cast("long")).alias(f"null_{c}") for c in required],
    )
    flags = silver.select(*KEYS, F.explode("dq_flags").alias("flag")).groupBy(*KEYS, "flag").count()
    binned = silver.select(*KEYS, *[_bin(v, e).alias(v) for v in (hist) for e in [hist[v]]])
    pairs = F.array(*[F.struct(F.lit(v).alias("var"), F.col(v).alias("bin")) for v in hist])
    hists = (
        binned.select(*KEYS, F.explode(pairs).alias("h"))
        .select(*KEYS, "h.var", "h.bin")
        .where(F.col("bin").isNotNull())
        .groupBy(*KEYS, "var", "bin")
        .count()
    )
    out: dict[tuple[str, str], dict] = {}

    def slot(r) -> dict:
        k = (f"{int(r['year']):04d}-{int(r['month']):02d}", r["source"])
        return out.setdefault(
            k,
            {
                "rows": 0,
                "flags": {},
                "nulls": {},
                "hist": {v: [0] * (len(e) + 1) for v, e in hist.items()},
            },
        )

    for r in base.collect():
        p = slot(r)
        p["rows"] = int(r["rows"])
        p["nulls"] = {c: int(r[f"null_{c}"] or 0) for c in required}
    for r in flags.collect():
        slot(r)["flags"][r["flag"]] = int(r["count"])
    for r in hists.collect():
        slot(r)["hist"][r["var"]][int(r["bin"])] = int(r["count"])
    return out


def _period_filter(periods: list[str]):
    cond = F.lit(False)
    for p in periods:
        y, m = p.split("-")
        cond = cond | ((F.col("year") == int(y)) & (F.col("month") == int(m)))
    return cond


def _read_json(store: fs.FileSystem, path: str) -> dict | None:
    if not store.get_file_info(path).is_file:
        return None
    with store.open_input_stream(path) as f:
        return json.loads(f.read())


def _write_json(store: fs.FileSystem, path: str, data) -> None:
    with store.open_output_stream(path) as f:
        f.write(json.dumps(data, sort_keys=True).encode())


def silver_periods(store: fs.FileSystem) -> list[str]:
    infos = store.get_file_info(fs.FileSelector(key(SILVER_TRIPS), recursive=False))
    periods = []
    for year in (i for i in infos if i.type == fs.FileType.Directory):
        for month in store.get_file_info(fs.FileSelector(year.path)):
            if month.type == fs.FileType.Directory and "month=" in month.path:
                y = year.path.rsplit("year=", 1)[1]
                m = month.path.rsplit("month=", 1)[1]
                periods.append(f"{int(y):04d}-{int(m):02d}")
    return sorted(periods)


def refresh_profiles(spark, rules: dict) -> dict[tuple[str, str], dict]:
    """Profile mọi tháng silver; dùng lại cache khi manifest B1 không đổi.

    Tháng crawl (từ SIM_START) luôn tính lại vì B1 ghi đè theo từng lần recompute.
    """
    store = object_store()
    profiles, stale, stamps = {}, [], {}
    for period in silver_periods(store):
        manifest = _read_json(store, key(MANIFEST_DIR, f"{period}.json")) or {}
        stamp = manifest.get("written_at")
        cached = _read_json(store, key(PROFILE_DIR, f"{period}.json"))
        crawl = period >= SIM_START[:7]
        if cached and not crawl and stamp and cached.get("manifest_written_at") == stamp:
            for source, prof in cached["sources"].items():
                profiles[(period, source)] = prof
        else:
            stale.append(period)
            stamps[period] = stamp
    if stale:
        silver = spark.read.parquet(s3a(SILVER_TRIPS)).where(_period_filter(stale))
        fresh = profile(silver, rules)
        profiles.update(fresh)
        for period in stale:
            sources = {s: p for (pp, s), p in fresh.items() if pp == period}
            _write_json(
                store,
                key(PROFILE_DIR, f"{period}.json"),
                {"manifest_written_at": stamps[period], "sources": sources},
            )
    return profiles


# ---- đánh giá (thuần Python)


def psi(expected: list[int], actual: list[int], eps: float = 1e-4) -> float:
    """Population Stability Index giữa hai histogram cùng bin."""
    te, ta = sum(expected), sum(actual)
    if not te or not ta:
        return 0.0
    total = 0.0
    for e, a in zip(expected, actual, strict=True):
        pe, pa_ = max(e / te, eps), max(a / ta, eps)
        total += (pa_ - pe) * math.log(pa_ / pe)
    return total


def _level(value: float, limit: dict) -> str:
    if limit.get("error") is not None and value > limit["error"]:
        return "error"
    if limit.get("warn") is not None and value > limit["warn"]:
        return "warn"
    return "ok"


def evaluate(profiles: dict[tuple[str, str], dict], rules: dict) -> list[dict]:
    """Mỗi phần tử: period, source, check, value, warn, error, level, note."""
    checks: list[dict] = []
    exempt = {e["period"]: e["reason"] for e in rules.get("psi_exempt", [])}
    window = rules["psi"]["baseline_months"]

    min_rows = rules.get("min_rows", 0)
    overrides = rules.get("source_flag_rates", {})

    def add(period, source, check, value, limit, note=""):
        level = _level(value, limit)
        rows = profiles[(period, source)]["rows"]
        if level == "error" and check != "rows" and rows < min_rows:
            # quá ít dòng thì tỉ lệ nhiễu, chỉ cảnh báo
            level, note = "warn", f"{rows} dòng < min_rows {min_rows}"
        checks.append(
            {
                "period": period,
                "source": source,
                "check": check,
                "value": round(float(value), 6),
                "warn": limit.get("warn"),
                "error": limit.get("error"),
                "level": level,
                "note": note,
            }
        )

    by_source: dict[str, list[str]] = {}
    for period, source in sorted(profiles):
        by_source.setdefault(source, []).append(period)
    for (period, source), prof in sorted(profiles.items()):
        rows = prof["rows"]
        add(period, source, "rows", 0 if rows > 0 else 1, {"error": 0}, f"{rows} dòng")
        if not rows:
            continue
        for flag, limit in {**rules["flag_rates"], **overrides.get(source, {})}.items():
            add(period, source, f"flag:{flag}", prof["flags"].get(flag, 0) / rows, limit)
        for col, count in prof["nulls"].items():
            add(period, source, f"null:{col}", count / rows, rules["null_rate"])
        # PSI so với gộp `window` tháng trước cùng nguồn
        history = [p for p in by_source[source] if p < period][-window:]
        if len(history) < window:
            continue
        for var, counts in prof["hist"].items():
            ref = [
                sum(c)
                for c in zip(*(profiles[(p, source)]["hist"][var] for p in history), strict=True)
            ]
            limit = dict(rules["psi"]["limit"])
            note = ""
            if period in exempt:
                limit["error"], note = None, f"miễn error: {exempt[period]}"
            add(period, source, f"psi:{var}", psi(ref, counts), limit, note)
    return checks


# ---- ghi báo cáo


def write_report(checks: list[dict], run_id: str, cutoff: str | None) -> dict:
    now = datetime.now(UTC).isoformat()
    rows = [{**c, "run_id": run_id, "checked_at": now} for c in checks]
    table = pa.Table.from_pylist(rows)
    store = object_store()
    with store.open_output_stream(key(GOLD, "dq_report", "part-0.parquet")) as f:
        pq.write_table(table, f, compression="zstd")
    summary = {
        "run_id": run_id,
        "batch_cutoff": cutoff,
        "checked_at": now,
        "checks": len(rows),
        "warn": sum(c["level"] == "warn" for c in rows),
        "error": sum(c["level"] == "error" for c in rows),
        "periods": len({c["period"] for c in rows}),
    }
    summary["status"] = "failed" if summary["error"] else "success"
    es = esu.client()
    es.index(index="dq-checks", id=run_id, document={**summary, "kind": "summary"})
    issues = [
        {
            "_index": "dq-checks",
            "_id": f"{run_id}|{c['period']}|{c['source']}|{c['check']}",
            "kind": "issue",
            **c,
            "run_id": run_id,
            "checked_at": now,
        }
        for c in rows
        if c["level"] != "ok"
    ]
    if issues:
        from elasticsearch import helpers

        # ES ánh xạ period kiểu ngày. Giữ nhãn "crawl" trong Parquet và ID để đối soát.
        for issue in issues:
            if issue["check"].startswith("c5."):
                issue.pop("period")
        helpers.bulk(es, issues)
    return summary


def reconcile_history(store, start, end, run_id):
    """Đối chiếu manifest với footer Parquet, không đọc lại nội dung Silver."""
    periods = b1.bronze_periods(store, start, end)
    if not periods:
        raise RuntimeError("Thiếu dữ liệu Bronze lịch sử")
    for period, path in periods.items():
        manifest = b1.read_manifest(store, period)
        if not manifest or manifest.get("period") != period:
            raise RuntimeError(f"{period}: thiếu manifest B1 hoặc sai tháng")
        bronze = b1.parquet_rows(store, path)
        silver, quarantine = b1.silver_counts(store, period)
        deferred = manifest.get("rows_deferred", 0)
        if deferred and manifest.get("run_id") != run_id:
            raise RuntimeError(f"{period}: manifest còn dòng chờ từ lần chạy trước")
        b1.check_counts(period, bronze, silver + deferred, quarantine)
        for field, count in (
            ("rows_bronze", bronze),
            ("rows_silver", silver),
            ("rows_quarantine", quarantine),
        ):
            if manifest.get(field) != count:
                raise RuntimeError(f"{period}: {field} không khớp manifest B1")


def reconcile_crawl(report):
    """Chặn chuyến thiếu, chỉ cảnh báo khi đã nhận nhưng sai phiên bản cuối."""
    counts = report.agg(F.sum("missing"), F.sum("wrong_final_version")).first()
    return [
        dict(
            period="crawl",
            source="crawler",
            check="c5." + name,
            value=float(n or 0),
            warn=0.0 if severity == "warn" else None,
            error=0.0 if severity == "error" else None,
            level=severity if n else "ok",
            note="",
        )
        for name, n, severity in (
            ("missing", counts[0], "error"),
            ("wrong_final_version", counts[1], "warn"),
        )
    ]


def run(
    spark, run_id: str, cutoff: str | None = None, rules: dict | None = None, *, crawl=None
) -> dict:
    rules = rules or load_rules()
    checks = evaluate(refresh_profiles(spark, rules), rules)
    if crawl is not None:
        checks.extend(reconcile_crawl(crawl))
    summary = write_report(checks, run_id, cutoff)
    if summary["error"]:
        worst = [c for c in checks if c["level"] == "error"][:5]
        raise RuntimeError(f"DQ gate lỗi {summary['error']} kiểm tra, ví dụ: {worst}")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", default=f"dc6-{datetime.now(UTC):%Y%m%dT%H%M%S}")
    parser.add_argument("--profile-only", action="store_true")
    args = parser.parse_args()
    spark = build_spark_session("dc6-gates")
    try:
        rules = load_rules()
        if args.profile_only:
            profiles = refresh_profiles(spark, rules)
            print(json.dumps({f"{p}|{s}": v for (p, s), v in sorted(profiles.items())}))
            return
        print(json.dumps(run(spark, args.run_id, rules=rules), indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
