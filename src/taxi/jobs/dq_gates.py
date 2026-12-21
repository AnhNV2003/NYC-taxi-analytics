"""DC6: kiểm tra đầu ra B1 trước khi B3 và O3 thay đổi view."""

import hashlib
import logging
import math
from collections import Counter

import yaml
from pyspark.sql import functions as F

from project_config import HISTORICAL_START, PROJECT_ROOT, SIM_START
from taxi.jobs import b1_silver as b1
from taxi.jobs.bronze_to_silver import history_end, local_time
from taxi.rules import load_rules
from taxi.storage import GOLD, SILVER_QUARANTINE, SILVER_TRIPS, key, object_store, s3a

CONFIG = PROJECT_ROOT / "conf" / "dq_expectations.yaml"
LOG = logging.getLogger(__name__)


def expectations(path=CONFIG):
    cfg = yaml.safe_load(path.read_text(encoding="utf8"))
    rules = load_rules()
    flags = {r.id for r in rules.rules if r.action == "flag"} | set(rules.external_flags)
    if flags != set(cfg["flag_max"]) or not all(0 <= v <= 1 for v in cfg["flag_max"].values()):
        raise ValueError("Ngưỡng cờ DC6 không khớp rulebook")
    if any(cfg["levels"][k] not in ("warn", "error") for k in ("psi", "flag_rate")):
        raise ValueError("Mức DC6 phải là warn hoặc error")
    if not cfg["required"] or not cfg["baseline"] or not cfg["psi_limit"] > 0:
        raise ValueError("Thiếu cấu hình kiểm tra DC6")
    for name, spec in cfg["baseline"].items():
        cuts, counts = spec["cuts"], spec["counts"]
        if (
            sorted(set(cuts)) != cuts
            or len(counts) != len(cuts) + 1
            or min(counts) < 0
            or not sum(counts)
        ):
            raise ValueError(f"Phân phối gốc không hợp lệ: {name}")
    return cfg


def psi(base, current):
    """Theo E6, chỉ làm trơn các khoảng có quan sát ở ít nhất một phía."""
    cells = [(a, b) for a, b in zip(base, current, strict=True) if a or b]
    if not sum(base) or not sum(current):
        raise ValueError("PSI cần hai phân phối có dữ liệu")
    n, m = sum(base) + 0.5 * len(cells), sum(current) + 0.5 * len(cells)
    result = 0.0
    for a, b in cells:
        p, q = (a + 0.5) / n, (b + 0.5) / m
        result += (q - p) * math.log(q / p)
    return result


def check(period, metric, value, limit, level="error", *, exact=False, strict=False):
    passed = value == limit if exact else (value < limit if strict else value <= limit)
    return dict(
        period=period,
        metric=metric,
        value=float(value),
        limit=float(limit),
        status="success" if passed else level,
    )


def monthly(silver, cfg):
    """Một phép tổng hợp Spark theo tháng, chỉ đưa số đếm về driver."""
    aggs = [F.count("*").alias("rows")]
    for name in cfg["required"]:
        aggs.append(F.count_if(F.col(name).isNull()).alias("null_" + name))
    for flag in cfg["flag_max"]:
        aggs.append(F.count_if(F.array_contains("dq_flags", flag)).alias("flag_" + flag))
    for name, spec in cfg["baseline"].items():
        x = F.col(name)
        # Dùng số đếm tích luỹ để mỗi biên chỉ cần một phép so sánh.
        for i, edge in enumerate(spec["cuts"]):
            aggs.append(F.count_if(x < edge).alias(f"{name}_{i}"))
        aggs.append(F.count(x).alias(name))
    for row in silver.groupBy("year", "month").agg(*aggs).collect():
        period = f"{int(row.year):04d}-{int(row.month):02d}"
        for name in cfg["required"]:
            yield check(period, "null." + name, row["null_" + name], 0)
        for flag, limit in cfg["flag_max"].items():
            yield check(
                period,
                "flag." + flag,
                row["flag_" + flag] / row.rows,
                limit,
                cfg["levels"]["flag_rate"],
            )
        for name, spec in cfg["baseline"].items():
            if not row[name]:
                yield check(period, "null." + name, row.rows, 0)
                continue
            cumulative = [0] + [row[f"{name}_{i}"] for i in range(len(spec["cuts"]))] + [row[name]]
            hist = [b - a for a, b in zip(cumulative[:-1], cumulative[1:], strict=True)]
            yield check(
                period,
                "psi." + name,
                psi(spec["counts"], hist),
                cfg["psi_limit"],
                cfg["levels"]["psi"],
                strict=True,
            )


def history_checks(store, run_id, cutoff):
    periods = b1.bronze_periods(store, HISTORICAL_START[:7], history_end(cutoff))
    if not periods:
        raise RuntimeError("Thiếu dữ liệu Bronze lịch sử")
    for period, path in periods.items():
        manifest = b1.read_manifest(store, period)
        if not manifest:
            yield check(period, "missing_manifest", 1, 0)
            continue
        deferred = manifest.get("rows_deferred", 0)
        if deferred and manifest["run_id"] != run_id:
            yield check(period, "stale_manifest", 1, 0)
        bronze = b1.parquet_rows(store, path)
        clean, rejected = b1.silver_counts(store, period)
        yield check(period, "rows_bronze", bronze, manifest["rows_bronze"], exact=True)
        yield check(period, "rows_silver", clean, manifest["rows_silver"], exact=True)
        yield check(period, "rows_quarantine", rejected, manifest["rows_quarantine"], exact=True)
        yield check(period, "balance", clean + rejected + deferred, bronze, exact=True)


def crawl_balance(spark, store, silver, run_id, totals):
    """Đối chiếu với số phiên bản mới nhất B1 đã báo cho Airflow."""
    start = local_time(SIM_START)
    current = (F.col("batch_run_id") == run_id) & (
        F.col("year") * 100 + F.col("month") >= start.year * 100 + start.month
    )
    clean = silver.where(current).count()
    rejected = 0
    if b1.parquet_rows(store, key(SILVER_QUARANTINE)):
        rejected = spark.read.parquet(s3a(SILVER_QUARANTINE)).where(current).count()
    for name, actual in (("silver", clean), ("quarantine", rejected), ("latest", clean + rejected)):
        yield check(
            "crawl", "rows_" + name, actual, totals.get("crawl_rows_" + name, 0), exact=True
        )


def crawl_checks(spark, cutoff):
    from taxi.adapters.spark import parse_values
    from taxi.jobs.c5_reconcile import read_raw, read_truth, trip_report

    since = local_time(SIM_START).replace(tzinfo=None)
    edge = local_time(cutoff).replace(tzinfo=None)
    if edge > since:
        report = trip_report(
            parse_values(read_raw(spark, "bronze")), read_truth(spark, "truth"), edge, since
        )
        counts = report.agg(F.sum("missing"), F.sum("wrong_final_version")).first()
        for name, n in zip(("missing", "wrong_final_version"), counts, strict=True):
            yield check("crawl", "c5." + name, n or 0, 0)


def report_path(run_id):
    folder = "run_key=" + hashlib.sha256(run_id.encode()).hexdigest()
    return s3a(GOLD, "tv1_dq_report", folder)


def write_report(spark, checks, run_id, cutoff):
    # Mỗi run chỉ thay thế báo cáo của chính nó khi Airflow retry.
    report = spark.createDataFrame(checks).withColumn("run_id", F.lit(run_id))
    report.withColumn("batch_cutoff", F.lit(cutoff)).coalesce(1).write.mode("overwrite").parquet(
        report_path(run_id)
    )


def run(spark, run_id, cutoff, es):
    """Ghi kết quả trước khi báo lỗi để Airflow giữ nguyên view đang phục vụ."""
    checks = []
    document = {"run_id": run_id, "batch_cutoff": cutoff, "status": "error"}
    try:
        cfg = expectations()
        store = object_store()
        checks.extend(history_checks(store, run_id, cutoff))
        silver = spark.read.parquet(s3a(SILVER_TRIPS))
        checks.extend(monthly(silver, cfg))
        if local_time(cutoff) > local_time(SIM_START):
            totals = es.get(index="batch-runs", id=run_id)["_source"]["rows"]
            checks.extend(crawl_balance(spark, store, silver, run_id, totals))
        checks.extend(crawl_checks(spark, cutoff))
        counts = Counter(r["status"] for r in checks)
        issues = [r for r in checks if r["status"] != "success"]
        document.update(
            periods=len({r["period"] for r in checks if r["period"] != "crawl"}),
            errors=counts["error"],
            warnings=counts["warn"],
            issues=issues,
        )
        write_report(spark, checks, run_id, cutoff)
        for issue in issues:
            LOG.warning("DC6 %s", issue)
        if counts["error"]:
            raise RuntimeError(f"DC6 có {counts['error']} lỗi, giữ nguyên view cũ")
        document["status"] = "warn" if counts["warn"] else "success"
    except Exception as exc:
        document["message"] = str(exc)[:500]
        if "errors" not in document:
            # Parquet không đọc được hoặc cấu hình lỗi trước khi tổng hợp.
            checks.append(check("run", "execution_error", 1, 0))
            document["errors"] = sum(r["status"] == "error" for r in checks)
            try:
                write_report(spark, checks, run_id, cutoff)
            except Exception:
                LOG.exception("Không ghi được báo cáo DC6 cho %s", run_id)
        raise
    finally:
        es.index(index="dq-checks", id=f"tv1-{run_id}", document=document)
    return document
