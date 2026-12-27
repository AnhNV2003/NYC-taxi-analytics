"""Kiểm tra sức khoẻ dịch vụ qua HTTP/Kafka; dùng chung cho healthcheck và trang tổng quan."""

from __future__ import annotations

import json
import os
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from urllib.error import HTTPError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
TOPICS = ["raw.curb.api", "raw.cmt.files", "raw.mh.push", "raw.portal.html", "raw.dlq"]
DAGS = ["lambda_recompute", "ml_forecast", "ml_retrain", "maintenance"]
LEVELS = ("ok", "warn", "error")


class CheckError(Exception):
    """Thành phần không đạt."""


@dataclass
class Status:
    level: str
    detail: str
    items: list[dict] = field(default_factory=list)


@dataclass
class Targets:
    es_url: str = "http://localhost:9200"
    kibana_url: str = "http://localhost:5601"
    kafka_bootstrap: str = "localhost:9092"
    silo_url: str = "http://localhost:9000"
    spark_url: str = "http://localhost:38080"
    airflow_url: str = "http://localhost:8080"
    sim_url: str = "http://localhost:8000"
    api_url: str = "http://localhost:8001"
    sim_end: str = "2026-10-01"
    crawler_minutes: float = 5
    stream_hours: float = 2
    forecast_hours: float = 3
    timeout: float = 4

    @classmethod
    def from_env(cls, **overrides) -> Targets:
        env = {
            "es_url": "ES_URL",
            "kibana_url": "KIBANA_URL",
            "kafka_bootstrap": "KAFKA_BOOTSTRAP",
            "silo_url": "MINIO_ENDPOINT",
            "spark_url": "SPARK_MASTER_UI_URL",
            "airflow_url": "AIRFLOW_URL",
            "sim_url": "SIM_URL",
            "api_url": "QUERY_API_URL",
            "sim_end": "SIM_END",
        }
        values = {key: os.environ[name] for key, name in env.items() if os.environ.get(name)}
        return cls(**{**values, **overrides})

    @property
    def end(self) -> datetime:
        # sau SIM_END không còn chuyến mới, chuyến trễ vẫn công bố tới hết giờ cuối
        return datetime.fromisoformat(self.sim_end).replace(tzinfo=NY)


def http_json(url: str, timeout: float, body: dict | None = None):
    """GET (hoặc POST nếu có body) và trả JSON; 404 trả None."""
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"} if data else {}
    try:
        with urlopen(Request(url, data=data, headers=headers), timeout=timeout) as response:
            return json.load(response)
    except HTTPError as exc:
        if exc.code == 404:
            return None
        raise


def parse_ts(text: str) -> datetime:
    """ISO -> datetime; không có offset thì coi là giờ New York (đồng hồ ảo)."""
    value = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return value if value.tzinfo else value.replace(tzinfo=NY)


def virtual_lag(latest: datetime, now: datetime, end: datetime) -> timedelta:
    """Độ trễ dữ liệu theo giờ ảo; sau khi hết dữ liệu giả lập thì so với `end`."""
    return min(now, end) - latest


def check_lag(name: str, latest: datetime | None, now: datetime, end: datetime, limit: float):
    if latest is None:
        raise CheckError(f"no {name} data yet")
    lag = virtual_lag(latest, now, end)
    hours = max(lag.total_seconds(), 0) / 3600
    detail = f"latest {latest.astimezone(NY):%Y-%m-%d %H:%M}, lag {hours:.1f} simulated h"
    if lag > timedelta(hours=limit):
        raise CheckError(detail)
    return detail


def es_newest(t: Targets, index: str, field_name: str, query: dict | None = None):
    body = {
        "size": 0,
        "query": query or {"match_all": {}},
        "aggs": {"m": {"max": {"field": field_name}}},
    }
    res = http_json(f"{t.es_url}/{index}/_search", t.timeout, body)
    value = res and res["aggregations"]["m"].get("value_as_string")
    return parse_ts(value) if value else None


def virtual_now(t: Targets) -> datetime:
    return parse_ts(http_json(f"{t.sim_url}/clock", t.timeout)["virtual_now"])


def check_elasticsearch(t: Targets) -> Status:
    health = http_json(f"{t.es_url}/_cluster/health", t.timeout)
    detail = (
        f"{health['status']}, {health['number_of_nodes']} nodes, "
        f"{health['active_shards']} shards, {health['unassigned_shards']} unassigned"
    )
    if health["status"] == "red":
        raise CheckError(detail)
    return Status("ok" if health["status"] == "green" else "warn", detail)


def check_kibana(t: Targets) -> Status:
    level = http_json(f"{t.kibana_url}/api/status", t.timeout)["status"]["overall"]["level"]
    if level not in ("available", "degraded"):
        raise CheckError(level)
    return Status("ok" if level == "available" else "warn", level)


def under_replicated(topics) -> list[str]:
    """Partition có ISR ít hơn số replica (metadata của confluent_kafka)."""
    return [
        f"{name}/{pid}"
        for name, meta in topics.items()
        for pid, part in meta.partitions.items()
        if len(part.isrs) < len(part.replicas)
    ]


def check_kafka(t: Targets) -> Status:
    from confluent_kafka.admin import AdminClient

    client = AdminClient(
        {
            "bootstrap.servers": t.kafka_bootstrap,
            "log_level": 0,
            "socket.timeout.ms": int(t.timeout * 1000),
        }
    )
    meta = client.list_topics(timeout=t.timeout)
    topics = {name: topic for name, topic in meta.topics.items() if not name.startswith("__")}
    missing = [name for name in TOPICS if name not in topics]
    under = len(under_replicated(topics))
    detail = (
        f"{len(meta.brokers)} brokers, {len(topics)} topics, {under} under-replicated partitions"
    )
    if missing:
        raise CheckError(f"missing topics {missing}; {detail}")
    return Status("warn" if under else "ok", detail)


def check_silo(t: Targets) -> Status:
    with urlopen(f"{t.silo_url}/minio/health/live", timeout=t.timeout):
        pass
    try:
        with urlopen(f"{t.silo_url}/minio/health/cluster", timeout=t.timeout):
            return Status("ok", "live, write quorum OK")
    except HTTPError:
        return Status("warn", "live, write quorum lost")


def check_spark(t: Targets) -> Status:
    info = http_json(f"{t.spark_url}/json/", t.timeout)
    alive = info.get("aliveworkers", 0)
    apps = info.get("activeapps", [])
    detail = f"master {info.get('status', '?')}, {alive} live workers, {len(apps)} running apps"
    if info.get("status") != "ALIVE":
        raise CheckError(detail)
    items = [
        {"name": app.get("name", "?"), "level": "ok", "detail": app.get("state", "")}
        for app in apps
    ]
    return Status("ok" if alive else "warn", detail, items)


def check_airflow(t: Targets) -> Status:
    health = http_json(f"{t.airflow_url}/api/v2/monitor/health", t.timeout)
    bad = [k for k, v in health.items() if isinstance(v, dict) and v.get("status") != "healthy"]
    if bad:
        raise CheckError(f"unhealthy: {bad}")
    dags = http_json(f"{t.airflow_url}/api/v2/dags?limit=100", t.timeout)
    found = {d["dag_id"]: d for d in dags["dags"]}
    missing = [d for d in DAGS if d not in found]
    if missing:
        raise CheckError(f"missing DAGs {missing}")
    items = []
    for dag in DAGS:
        params = urlencode({"limit": 1, "order_by": "-logical_date"})
        runs = http_json(f"{t.airflow_url}/api/v2/dags/{quote(dag)}/dagRuns?{params}", t.timeout)[
            "dag_runs"
        ]
        state = runs[0]["state"] if runs else "not run yet"
        level = "warn" if state == "failed" else "ok"
        paused = ", paused" if found[dag]["is_paused"] else ""
        items.append({"name": dag, "level": level, "detail": state + paused})
    failed = [item["name"] for item in items if item["level"] != "ok"]
    detail = "all DAGs loaded" + (f", last run failed: {', '.join(failed)}" if failed else "")
    return Status("warn" if failed else "ok", detail, items)


def check_simulator(t: Targets) -> Status:
    clock = http_json(f"{t.sim_url}/clock", t.timeout)
    state = "finished" if clock.get("finished") else f"x{clock['speedup']:g}"
    return Status("ok", f"simulated time {clock['virtual_now'][:19]} ({state})")


def check_crawler(t: Targets) -> Status:
    latest = es_newest(t, "crawler-metrics", "@timestamp")
    if latest is None:
        raise CheckError("no crawler metrics yet")
    age = datetime.now(UTC) - latest
    detail = f"last metrics {age.total_seconds() / 60:.1f} min ago"
    if age > timedelta(minutes=t.crawler_minutes):
        raise CheckError(detail)
    return Status("ok", detail)


def check_stream(t: Targets) -> Status:
    latest = es_newest(t, "realtime-zone-demand", "window_start", {"term": {"grain": "1h"}})
    return Status("ok", check_lag("realtime", latest, virtual_now(t), t.end, t.stream_hours))


def check_lambda(t: Targets) -> Status:
    doc = http_json(f"{t.es_url}/lambda-state/_doc/zone-demand", t.timeout)
    if not doc or not doc.get("found"):
        raise CheckError("no lambda state yet")
    state = doc["_source"]
    mounted = set(http_json(f"{t.es_url}/_alias/zone-demand", t.timeout) or {})
    if mounted != {state["batch_index"], state["realtime_index"]}:
        raise CheckError(f"zone-demand alias points to {sorted(mounted)}, not the lambda state")
    api = http_json(f"{t.api_url}/health", t.timeout)
    if api.get("status") != "ok":
        raise CheckError(f"API: {api}")
    return Status("ok", f"batch_cutoff {state['batch_cutoff']}, API ok")


def check_forecast(t: Targets) -> Status:
    latest = es_newest(t, "ml-demand-forecast", "forecast_made_at")
    return Status("ok", check_lag("forecast", latest, virtual_now(t), t.end, t.forecast_hours))


Check = Callable[[Targets], Status]
CHECKS: list[tuple[str, Check]] = [
    ("elasticsearch", check_elasticsearch),
    ("kibana", check_kibana),
    ("kafka", check_kafka),
    ("silo", check_silo),
    ("spark", check_spark),
    ("airflow", check_airflow),
    ("simulator", check_simulator),
    ("crawler", check_crawler),
    ("stream", check_stream),
    ("lambda", check_lambda),
    ("forecast", check_forecast),
]
CARDS = [
    ("kafka", "Kafka"),
    ("elasticsearch", "Elasticsearch"),
    ("kibana", "Kibana"),
    ("silo", "Silo"),
    ("spark", "Spark"),
    ("airflow", "Airflow"),
]
PIPELINE = [
    ("simulator", "Simulator clock"),
    ("crawler", "Crawler"),
    ("stream", "Speed layer"),
    ("lambda", "Lambda + API"),
    ("forecast", "ML forecast"),
]

# pool dùng chung; luồng treo chỉ chiếm chỗ tới khi timeout socket của chính nó
_POOL = ThreadPoolExecutor(max_workers=16, thread_name_prefix="overview")


def safe(check: Check, t: Targets) -> Status:
    try:
        return check(t)
    except Exception as exc:  # mỗi thành phần báo riêng
        return Status("error", f"{type(exc).__name__}: {exc}"[:300])


def run_checks(t: Targets, checks: list[tuple[str, Check]], deadline: float) -> dict[str, Status]:
    """Chạy song song; check quá `deadline` giây bị báo lỗi thay vì làm treo cả trang."""
    futures = {name: _POOL.submit(safe, check, t) for name, check in checks}
    wait(futures.values(), timeout=deadline)
    return {
        name: future.result() if future.done() else Status("error", "timed out")
        for name, future in futures.items()
    }


def worst(levels) -> str:
    return max(levels, key=LEVELS.index, default="ok")


def overview(t: Targets, checks: list[tuple[str, Check]] = CHECKS, deadline: float = 6) -> dict:
    results = run_checks(t, checks, deadline)
    cards = [
        {"id": key, "name": name, **vars(results[key])} for key, name in CARDS if key in results
    ]
    items = [
        {"name": name, "level": results[key].level, "detail": results[key].detail}
        for key, name in PIPELINE
        if key in results
    ]
    if items:
        failed = [item["name"] for item in items if item["level"] != "ok"]
        cards.append(
            {
                "id": "pipeline",
                "name": "Pipeline",
                "level": worst(item["level"] for item in items),
                "detail": "Failing: " + ", ".join(failed) if failed else "Data is flowing normally",
                "items": items,
            }
        )
    return {"checked_at": datetime.now(UTC).isoformat(), "cards": cards}
