"""D1: kiểm tra sức khoẻ hệ thống Lambda trên một máy, in OK/FAIL cho từng thành phần.

Kiểm: Elasticsearch, Kibana, Kafka (topic raw.*), Silo (bucket), Airflow (health + DAG), simulator
(đồng hồ ảo), crawler (metrics mới), speed layer (độ trễ theo giờ ảo), alias Lambda + query API,
dự báo ML (độ trễ theo giờ ảo). Exit code 1 nếu có FAIL.

Chạy: `make health` (đổi ngưỡng bằng tham số, xem `--help`).
"""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import requests

from project_config import DEFAULT_ES_URL, DEFAULT_KAFKA_BOOTSTRAP, SIM_END
from taxi import es as esu
from taxi.storage import BUCKET, object_store

TOPICS = ["raw.curb.api", "raw.cmt.files", "raw.mh.push", "raw.portal.html", "raw.dlq"]
DAGS = ["lambda_recompute", "ml_forecast", "ml_retrain", "maintenance"]


class CheckError(Exception):
    """Thành phần không đạt."""


def parse_ts(text: str) -> datetime:
    """ISO -> datetime; không có offset thì coi là giờ New York (đồng hồ ảo)."""
    value = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return value if value.tzinfo else value.replace(tzinfo=esu.NY)


def virtual_lag(latest: datetime, now: datetime, end: datetime) -> timedelta:
    """Độ trễ dữ liệu theo giờ ảo; sau khi hết dữ liệu giả lập thì so với `end`."""
    return min(now, end) - latest


def check_lag(name: str, latest: datetime | None, now: datetime, end: datetime, limit: float):
    if latest is None:
        raise CheckError(f"chưa có dữ liệu {name}")
    lag = virtual_lag(latest, now, end)
    hours = max(lag.total_seconds(), 0) / 3600
    detail = f"mới nhất {latest.astimezone(esu.NY):%Y-%m-%d %H:%M}, trễ {hours:.1f} giờ ảo"
    if lag > timedelta(hours=limit):
        raise CheckError(detail)
    return detail


def newest(es, index: str, field: str, query: dict | None = None) -> datetime | None:
    if not es.indices.exists(index=index):
        return None
    res = es.search(
        index=index, size=0, query=query or {"match_all": {}}, aggs={"m": {"max": {"field": field}}}
    )
    value = res["aggregations"]["m"].get("value_as_string")
    return parse_ts(value) if value else None


def check_es(ctx):
    health = requests.get(f"{DEFAULT_ES_URL}/_cluster/health", timeout=10).json()
    if health["status"] == "red":
        raise CheckError("cluster red")
    return f"{health['status']}, {health['active_shards']} shard"


def check_kibana(ctx):
    status = requests.get(f"{ctx.kibana_url}/api/status", timeout=10).json()
    level = status["status"]["overall"]["level"]
    if level != "available":
        raise CheckError(level)
    return level


def check_kafka(ctx):
    from confluent_kafka.admin import AdminClient

    topics = AdminClient(
        {"bootstrap.servers": DEFAULT_KAFKA_BOOTSTRAP, "log_level": 0}
    ).list_topics(timeout=10)
    missing = [t for t in TOPICS if t not in topics.topics]
    if missing:
        raise CheckError(f"thiếu topic {missing}")
    return f"{len(topics.brokers)} broker, đủ {len(TOPICS)} topic"


def check_silo(ctx):
    from pyarrow import fs

    if object_store().get_file_info(BUCKET).type != fs.FileType.Directory:
        raise CheckError(f"không thấy bucket {BUCKET}")
    return f"bucket {BUCKET}"


def check_airflow(ctx):
    health = requests.get(f"{ctx.airflow_url}/api/v2/monitor/health", timeout=10).json()
    bad = [k for k, v in health.items() if isinstance(v, dict) and v.get("status") != "healthy"]
    if bad:
        raise CheckError(f"không healthy: {bad}")
    dags = requests.get(f"{ctx.airflow_url}/api/v2/dags", params={"limit": 100}, timeout=10).json()
    found = {d["dag_id"]: d for d in dags["dags"]}
    missing = [d for d in DAGS if d not in found]
    if missing:
        raise CheckError(f"thiếu DAG {missing}")
    paused = [d for d in DAGS if found[d]["is_paused"]]
    return "đủ DAG" + (f", đang tạm dừng: {', '.join(paused)}" if paused else "")


def check_simulator(ctx):
    clock = requests.get(f"{ctx.sim_url}/clock", timeout=10).json()
    ctx.virtual_now = parse_ts(clock["virtual_now"])
    state = "đã chạy hết" if clock.get("finished") else f"x{clock['speedup']:g}"
    return f"giờ ảo {clock['virtual_now']} ({state})"


def check_crawler(ctx):
    latest = newest(ctx.es, "crawler-metrics", "@timestamp")
    if latest is None:
        raise CheckError("chưa có crawler-metrics")
    age = datetime.now(UTC) - latest
    detail = f"metrics cách đây {age.total_seconds() / 60:.1f} phút"
    if age > timedelta(minutes=ctx.crawler_minutes):
        raise CheckError(detail)
    return detail


def check_stream(ctx):
    query = {"term": {"grain": "1h"}}
    latest = newest(ctx.es, "realtime-zone-demand", "window_start", query)
    return check_lag("realtime", latest, ctx.require_clock(), ctx.sim_end, ctx.stream_hours)


def check_lambda(ctx):
    state = ctx.es.get(index="lambda-state", id="zone-demand")["_source"]
    mounted = set(ctx.es.indices.get_alias(name="zone-demand").body)
    if mounted != {state["batch_index"], state["realtime_index"]}:
        raise CheckError(f"alias zone-demand trỏ {sorted(mounted)} khác lambda-state")
    api = requests.get(f"{ctx.api_url}/health", timeout=10).json()
    if api.get("status") != "ok":
        raise CheckError(f"API: {api}")
    return f"batch_cutoff {state['batch_cutoff']}, API ok"


def check_forecast(ctx):
    latest = newest(ctx.es, "ml-demand-forecast", "forecast_made_at")
    return check_lag("dự báo", latest, ctx.require_clock(), ctx.sim_end, ctx.forecast_hours)


CHECKS: list[tuple[str, Callable]] = [
    ("elasticsearch", check_es),
    ("kibana", check_kibana),
    ("kafka", check_kafka),
    ("silo", check_silo),
    ("airflow", check_airflow),
    ("simulator", check_simulator),
    ("crawler", check_crawler),
    ("stream", check_stream),
    ("lambda", check_lambda),
    ("forecast", check_forecast),
]


class Context:
    def __init__(self, args):
        self.__dict__.update(vars(args))
        self.es = esu.client()
        self.virtual_now: datetime | None = None
        # sau SIM_END không còn chuyến mới, nhưng chuyến trễ vẫn công bố tới hết giờ cuối
        self.sim_end = datetime.fromisoformat(SIM_END).replace(tzinfo=esu.NY)

    def require_clock(self) -> datetime:
        if self.virtual_now is None:
            raise CheckError("không đọc được đồng hồ simulator")
        return self.virtual_now


def run(ctx, checks=CHECKS) -> list[tuple[str, bool, str]]:
    results = []
    for name, check in checks:
        try:
            results.append((name, True, check(ctx)))
        except Exception as exc:  # mỗi thành phần báo riêng, không dừng cả lượt kiểm
            results.append((name, False, f"{type(exc).__name__}: {exc}"[:300]))
    return results


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--kibana-url", default=os.environ.get("KIBANA_URL", "http://localhost:5601")
    )
    parser.add_argument(
        "--airflow-url", default=os.environ.get("AIRFLOW_URL", "http://localhost:8080")
    )
    parser.add_argument("--sim-url", default=os.environ.get("SIM_URL", "http://localhost:8000"))
    parser.add_argument(
        "--api-url", default=os.environ.get("QUERY_API_URL", "http://localhost:8001")
    )
    parser.add_argument("--crawler-minutes", type=float, default=5, help="phút thật")
    parser.add_argument("--stream-hours", type=float, default=2, help="giờ ảo")
    parser.add_argument("--forecast-hours", type=float, default=3, help="giờ ảo")
    parser.add_argument("--skip", default="", help="bỏ qua thành phần, cách nhau dấu phẩy")
    args = parser.parse_args()
    skip = set(filter(None, args.skip.split(",")))
    results = run(Context(args), [c for c in CHECKS if c[0] not in skip])
    for name, ok, detail in results:
        print(f"{'OK  ' if ok else 'FAIL'}  {name:<13} {detail}")
    return 0 if all(ok for _, ok, _ in results) else 1


if __name__ == "__main__":
    sys.exit(main())
