"""O7: test end-to-end kiến trúc Lambda trên một stack riêng, không đụng stack đang chạy.

Dựng Silo, Kafka, Elasticsearch bằng compose project riêng (cổng, volume riêng), nạp 1 tháng
lịch sử từ dữ liệu mẫu R5, chạy simulator (kho `sim_store` dùng chung, đồng hồ riêng) + crawler +
S2/S4 + API trong N giờ ảo, gọi recompute đúng các bước của DAG `lambda_recompute`, rồi kiểm tra:

(a) alias `zone-demand` và API `/demand` khớp từng index quanh cutoff (`verify_lambda.verify`), và
    phía batch khớp số đếm từ silver đã đối chiếu với ground truth;
(b) bản sửa/huỷ đến muộn (C7): mỗi chuyến có phiên bản cuối công bố trước mốc chốt mang đúng
    `final_version`/`final_status` trong silver, không thiếu, không thừa chuyến;
(c) real-time cũ hơn `cutoff - 7 ngày` bị dọn khi handoff, phần trong hạn giữ lại;
(d) recompute lỗi giữa chừng (B4/O3 hỏng sau khi đã ghi một phần index) không đổi alias,
    `lambda-state` hay kết quả API; chạy lại thì đổi sang cutoff mới và vẫn khớp (a), (b).

Chạy: `make test-lambda` (khoảng 20 phút ở SIM_SPEEDUP=60). Exit code 1 nếu có phần FAIL.
Mặc định dọn sạch stack test khi xong (`--keep` để giữ lại xem log/dữ liệu).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import requests

ROOT = Path(__file__).resolve().parents[1]
PROJECT = "nyc-taxi-o7"
PY = sys.executable
# Cổng riêng của stack test (stack dev dùng 9000/9092/9200/8000/8001)
PORTS = {"silo": 9400, "silo_console": 9401, "kafka": 9492, "es": 9420, "sim": 8420, "api": 8421}
SIM_LINKS = ("curb", "cmt", "mh", "portal", "truth", "manifest.json")
RETENTION_DAYS = 7
NY = ZoneInfo("America/New_York")
STEP_FREE_GB = 4.5


def isolated_env(args, store: Path) -> dict[str, str]:
    env = {
        "COMPOSE_PROJECT_NAME": PROJECT,
        "SILO_API_PORT": str(PORTS["silo"]),
        "SILO_CONSOLE_PORT": str(PORTS["silo_console"]),
        "KAFKA_PORT": str(PORTS["kafka"]),
        "ES_PORT": str(PORTS["es"]),
        "ES_HEAP": args.es_heap,
        "MINIO_ENDPOINT": f"http://localhost:{PORTS['silo']}",
        "MINIO_BUCKET": "taxi-data",
        "KAFKA_BOOTSTRAP": f"localhost:{PORTS['kafka']}",
        "ES_URL": f"http://localhost:{PORTS['es']}",
        "SIM_URL": f"http://localhost:{PORTS['sim']}",
        "QUERY_API_URL": f"http://localhost:{PORTS['api']}",
        "SIM_STORE_DIR": str(store),
        "SIM_SPEEDUP": str(args.speedup),
        "SIM_CLOCK_START": args.start,
        "HISTORICAL_START": f"{args.history}-01",
        "DATASET_DIR": str(args.dataset_dir),
        "BATCH_LATENESS": "6",
        "SPARK_MASTER": "local[2]",
        "PYTHONPATH": str(ROOT / "src"),
    }
    return {**os.environ, **env}


def available_gb() -> float:
    for line in Path("/proc/meminfo").read_text().splitlines():
        if line.startswith("MemAvailable:"):
            return int(line.split()[1]) / 2**20
    return float("inf")


def capped(limit: str) -> list[str]:
    """Giới hạn RAM tiến trình con nếu có systemd-run."""
    if shutil.which("systemd-run"):
        return ["systemd-run", "--user", "--scope", "-q", "-p", f"MemoryMax={limit}"]
    return []


class Stack:
    """Hạ tầng + tiến trình của lần test; `down()` dọn hết."""

    def __init__(self, env: dict, logs: Path):
        self.env, self.logs, self.procs = env, logs, {}

    def compose(self, *cmd: str, check: bool = True) -> None:
        base = ["docker", "compose", "-p", PROJECT, "--env-file", ".env"]
        base += ["-f", "docker/compose.dev.yaml"]
        subprocess.run([*base, *cmd], cwd=ROOT, env=self.env, check=check)

    def up(self) -> None:
        self.compose("down", "-v", "--remove-orphans")
        self.compose("up", "-d", "--wait", "silo", "kafka", "elasticsearch")
        self.compose("up", "silo-init", "kafka-init")

    def start(self, name: str, cmd: list[str], memory: str = "1G", **extra) -> None:
        log = (self.logs / f"{name}.log").open("w")
        self.procs[name] = subprocess.Popen(
            [*capped(memory), *cmd],
            cwd=ROOT,
            env={**self.env, **extra},
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )

    def alive(self) -> None:
        dead = {n: p.returncode for n, p in self.procs.items() if p.poll() is not None}
        if dead:
            raise RuntimeError(f"Tiến trình đã dừng: {dead}, xem log ở {self.logs}")

    def stop(self) -> None:
        for proc in self.procs.values():
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGTERM)
        for proc in self.procs.values():
            try:
                proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)

    def down(self) -> None:
        self.stop()
        self.compose("down", "-v", "--remove-orphans", check=False)


def run(stack: Stack, name: str, cmd: list[str], check: bool = True, **extra) -> int:
    """Chạy job Spark/Python tới khi xong, RAM tối đa 4 GB; chờ máy đủ RAM trống trước khi chạy."""
    enough = lambda: available_gb() >= STEP_FREE_GB  # noqa: E731
    wait_for(f"{STEP_FREE_GB} GB RAM trống", enough, stack, 1800, 10)
    with (stack.logs / f"{name}.log").open("w") as log:
        code = subprocess.run(
            [*capped("4G"), *cmd],
            cwd=ROOT,
            env={**stack.env, **extra},
            stdout=log,
            stderr=subprocess.STDOUT,
        ).returncode
    if check and code:
        raise RuntimeError(f"{name} lỗi (exit {code}), xem {stack.logs / name}.log")
    return code


def wait_for(what: str, ready, stack: Stack, timeout: float, every: float = 5) -> None:
    deadline = time.monotonic() + timeout
    while not ready():
        stack.alive()
        if time.monotonic() > deadline:
            raise TimeoutError(f"Hết {timeout:.0f}s chờ {what}")
        time.sleep(every)


def virtual_now(env) -> datetime:
    clock = requests.get(env["SIM_URL"] + "/clock", timeout=10).json()
    return datetime.fromisoformat(clock["virtual_now"])


def wait_clock(stack: Stack, target: datetime, timeout: float) -> None:
    print(f"chờ giờ ảo {target:%Y-%m-%d %H:%M}", flush=True)
    wait_for(f"giờ ảo {target}", lambda: virtual_now(stack.env) >= target, stack, timeout)


# ---------------------------------------------------------------- recompute (các bước của DAG)
def recompute(stack: Stack, run_id: str, cutoff: datetime, fail_publish: bool = False) -> dict:
    from taxi import es as esu
    from taxi.orchestration import runtime

    es = esu.client()
    iso = runtime.compute_cutoff(run_id, cutoff.isoformat())
    clocks = {"silver_started": virtual_now(stack.env)}
    job = [PY, "src/taxi/orchestration/batch.py"]
    for step in ("silver", "gates", "gold") + (() if fail_publish else ("publish",)):
        run(stack, f"{run_id}-{step}", [*job, step, run_id, iso], SPARK_DRIVER_MEMORY="3g")
    if fail_publish:
        return {"cutoff": iso, **clocks}
    runtime.handoff(run_id, iso)
    es.update(index="batch-runs", id=run_id, doc={"status": "success"}, refresh=True)
    return {"cutoff": iso, **clocks}


# ---------------------------------------------------------------- đọc dữ liệu để kiểm tra
def ny_naive(series):
    """Cột thời gian pandas -> giờ New York không múi giờ (silver lưu UTC, truth lưu giờ NY)."""
    if getattr(series.dt, "tz", None) is not None:
        return series.dt.tz_convert("America/New_York").dt.tz_localize(None)
    return series


def read_silver(since: datetime, until: datetime):
    """Silver (trips_clean + quarantine) có pickup trong [since, until), mọi nguồn."""
    import pandas as pd
    import pyarrow.dataset as ds

    from taxi.storage import SILVER_QUARANTINE, SILVER_TRIPS, key, object_store

    store, frames = object_store(), []
    cols = ["trip_uid", "source", "record_version", "record_status", "pickup_datetime"]
    for prefix, extra in (
        (SILVER_TRIPS, ["pu_location_id", "is_valid_demand"]),
        (SILVER_QUARANTINE, []),
    ):
        data = ds.dataset(key(prefix), filesystem=store, format="parquet", partitioning="hive")
        frame = data.to_table(columns=cols + extra).to_pandas()
        frame["pickup_datetime"] = ny_naive(frame["pickup_datetime"])
        frame["clean"] = prefix == SILVER_TRIPS
        frames.append(frame)
    silver = pd.concat(frames, ignore_index=True)
    return silver[(silver.pickup_datetime >= since) & (silver.pickup_datetime < until)]


def read_truth(store: Path):
    import pandas as pd
    import pyarrow.parquet as pq

    frames = [pq.read_table(p).to_pandas() for p in sorted((store / "truth").glob("*.parquet"))]
    return pd.concat(frames, ignore_index=True)


def served_hours(es, index: str, since: datetime, until: datetime) -> dict[tuple, int]:
    """{(zone, giờ NY): pickups} grain 1h trong [since, until) qua index/alias."""
    from elasticsearch import helpers

    from taxi.es import iso_ny

    query = {
        "bool": {
            "filter": [
                {"term": {"grain": "1h"}},
                {"range": {"window_start": {"gte": iso_ny(since), "lt": iso_ny(until)}}},
            ]
        }
    }
    out = {}
    for hit in helpers.scan(es, index=index, query={"query": query}, _source=True):
        src = hit["_source"]
        hour = datetime.fromisoformat(src["window_start"]).astimezone(NY).replace(tzinfo=None)
        if src.get("pickups"):
            key = (int(src["zone_id"]), hour)
            out[key] = out.get(key, 0) + int(src["pickups"])
    return out


def api_hours(api: str, since: datetime, until: datetime) -> dict[tuple, int]:
    from taxi.es import iso_ny

    params = {"from": iso_ny(since), "to": iso_ny(until), "limit": 10000}
    rows = requests.get(api + "/demand", params=params, timeout=60).json()["rows"]
    out = {}
    for row in rows:
        hour = datetime.fromisoformat(row["window_start"]).astimezone(NY).replace(tzinfo=None)
        if row.get("pickups"):
            out[(int(row["zone_id"]), hour)] = int(row["pickups"])
    return out


def expected_hours(silver) -> dict[tuple, int]:
    """Số đón hợp lệ theo (zone, giờ) đúng định nghĩa B3 (is_valid_demand, bỏ zone 264/265)."""
    ok = silver[silver.clean & silver.is_valid_demand.fillna(False).astype(bool)]
    ok = ok[~ok.pu_location_id.isin([264, 265])]
    grouped = ok.groupby([ok.pu_location_id, ok.pickup_datetime.dt.floor("h")]).size()
    return {(int(z), h.to_pydatetime()): int(n) for (z, h), n in grouped.items()}


def diff(a: dict, b: dict) -> list:
    return sorted(k for k in a.keys() | b.keys() if a.get(k, 0) != b.get(k, 0))


# ---------------------------------------------------------------- các phần kiểm tra
def check_a(es, api: str, sim_start: datetime, cutoff: datetime) -> str:
    from verify_lambda import verify

    for attempt in range(3):  # real-time vẫn đang được S2 ghi: thử lại nếu đọc lệch nhịp
        try:
            verify(es, api, 3, None)
            break
        except AssertionError:
            if attempt == 2:
                raise
            time.sleep(15)
    served = served_hours(es, "zone-demand", sim_start, cutoff)
    expected = expected_hours(read_silver(sim_start, cutoff))
    bad = diff(served, expected)
    assert not bad, f"alias khác silver ở {len(bad)} ô, ví dụ {bad[:3]}"
    via_api = api_hours(api, sim_start, cutoff)
    bad = diff(via_api, expected)
    assert not bad, f"API khác silver ở {len(bad)} ô, ví dụ {bad[:3]}"
    return (
        f"{len(expected)} ô zone-giờ, {sum(expected.values()):,} chuyến từ {sim_start} tới cutoff"
    )


def check_b(truth, sim_start: datetime, cutoff: datetime, horizon: datetime) -> str:
    """C7: silver mang phiên bản cuối của mọi chuyến đã chốt trước `horizon` (giờ ảo)."""
    silver = read_silver(sim_start, cutoff)
    crawl = silver[silver.source.isin(["curb", "cmt", "mh"])]
    assert crawl.trip_uid.is_unique, "silver còn trùng trip_uid"
    scope = truth[(truth.pickup_datetime >= sim_start) & (truth.pickup_datetime < cutoff)]
    extra = crawl[~crawl.trip_uid.isin(truth.trip_uid)]
    assert extra.empty, (
        f"{len(extra)} chuyến lạ trong silver, ví dụ {extra.trip_uid.head(3).tolist()}"
    )
    scope = scope[~scope.any_corrupt]
    seen = scope[scope.first_available_at <= horizon]
    missing = seen[~seen.trip_uid.isin(crawl.trip_uid)]
    assert missing.empty, f"thiếu {len(missing)} chuyến, ví dụ {missing.trip_uid.head(3).tolist()}"
    settled = scope[scope.final_available_at <= horizon].merge(crawl, on="trip_uid")
    status = settled.final_status.map({"completed": "active", "voided": "voided"})
    wrong = settled[
        (settled.record_version != settled.final_version) | (settled.record_status != status)
    ]
    sample = wrong[["trip_uid", "record_version", "final_version", "record_status"]].head(3)
    assert wrong.empty, f"{len(wrong)} chuyến sai phiên bản cuối, ví dụ {sample.to_dict('records')}"
    late = settled[settled.final_available_at > settled.first_available_at]
    revised = int((late.final_version > 1).sum())
    voided = int((late.final_status == "voided").sum())
    assert revised and voided, "không có bản sửa/huỷ đến muộn nào trong khoảng test"
    return (
        f"{len(settled):,} chuyến đã chốt trước {horizon:%m-%d %H:%M} đúng phiên bản cuối, gồm "
        f"{revised} chuyến có bản sửa và {voided} chuyến bị huỷ đến muộn; {len(seen):,} chuyến đã "
        "công bố đều có trong silver"
    )


def inject_stale(es, cutoff: datetime) -> dict[str, datetime]:
    """Ghi 2 cửa sổ real-time giả: một quá hạn giữ (phải bị dọn), một còn trong hạn."""
    from taxi.es import iso_ny

    docs = {
        "o7-stale": cutoff - timedelta(days=RETENTION_DAYS + 1),
        "o7-recent": cutoff - timedelta(days=RETENTION_DAYS - 1),
    }
    for doc_id, start in docs.items():
        es.index(
            index="realtime-zone-demand",
            id=doc_id,
            refresh=True,
            document={
                "zone_id": 1,
                "grain": "1h",
                "layer": "realtime",
                "window_start": iso_ny(start),
                "window_end": iso_ny(start + timedelta(hours=1)),
                "pickups": 1,
            },
        )
    return docs


def check_c(es, cutoff: datetime) -> str:
    from taxi.es import iso_ny

    es.indices.refresh(index="realtime-zone-demand")
    assert not es.exists(index="realtime-zone-demand", id="o7-stale"), (
        "real-time quá hạn chưa bị dọn"
    )
    assert es.exists(index="realtime-zone-demand", id="o7-recent"), (
        "real-time trong hạn bị xoá nhầm"
    )
    old = iso_ny(cutoff - timedelta(days=RETENTION_DAYS))
    left = es.count(index="realtime-zone-demand", query={"range": {"window_start": {"lt": old}}})[
        "count"
    ]
    assert left == 0, f"còn {left} cửa sổ real-time cũ hơn {old}"
    hidden = es.count(index="zone-demand", query={"ids": {"values": ["o7-recent"]}})["count"]
    assert hidden == 0, "alias zone-demand vẫn phục vụ real-time trước cutoff"
    return f"đã dọn real-time trước {old}; bản trong hạn còn giữ nhưng không qua alias"


def serving_snapshot(es, api: str, cutoff: datetime) -> dict:
    from taxi.es import iso_ny
    from taxi.jobs.b4_publish import VIEWS

    aliases = [spec.alias for spec in VIEWS.values()] + ["zone-demand"]
    params = {"from": iso_ny(cutoff - timedelta(hours=3)), "to": iso_ny(cutoff), "limit": 10000}
    rows = requests.get(api + "/demand", params=params, timeout=60).json()["rows"]
    return {
        "aliases": {a: es.indices.get_alias(name=a).body for a in aliases},
        "state": es.get(index="lambda-state", id="zone-demand")["_source"],
        "api_batch": sorted(rows, key=lambda r: (r["window_start"], r["zone_id"])),
    }


def check_d(stack: Stack, es, api: str, run_id: str, cutoff: datetime) -> tuple[str, dict]:
    """Publish của lần recompute mới hỏng sau khi đã ghi một phần index: phục vụ không đổi."""
    from taxi.jobs import b4_publish as b4
    from taxi.orchestration import runtime

    served = datetime.fromisoformat(
        es.get(index="lambda-state", id="zone-demand")["_source"]["batch_cutoff"]
    )
    before = serving_snapshot(es, api, served.astimezone(NY).replace(tzinfo=None))
    info = recompute(stack, run_id, cutoff, fail_publish=True)
    suffix = hashlib.sha256(run_id.encode()).hexdigest()
    names = [b4.index_name(spec.name, suffix) for spec in b4.VIEWS.values()]
    # Khoá index của view cuối: B4 dựng xong các view trước rồi mới gặp lỗi ở view này
    es.indices.create(index=names[-1], aliases={"o7-fault-lock": {}})
    job = [PY, "src/taxi/orchestration/batch.py", "publish", run_id, info["cutoff"]]
    code = run(stack, f"{run_id}-publish-fault", job, check=False, SPARK_DRIVER_MEMORY="3g")
    assert code != 0, "publish không lỗi dù view cuối bị khoá, không kiểm được (d)"
    partial = [n for n in names[:-1] if es.indices.exists(index=n)]
    assert partial, "publish lỗi trước khi ghi index nào, chưa phải lỗi giữa chừng"
    after = serving_snapshot(es, api, served.astimezone(NY).replace(tzinfo=None))
    for part in ("aliases", "state", "api_batch"):
        assert after[part] == before[part], f"{part} đổi sau recompute lỗi"
    for name in partial:
        assert not es.indices.get_alias(index=name)[name]["aliases"], f"{name} đang được phục vụ"
    detail = (
        f"publish lỗi sau khi ghi {len(partial)}/{len(names)} index mới; alias, lambda-state và "
        f"{len(before['api_batch'])} dòng API giữ nguyên"
    )
    # Chạy lại bước hỏng như Airflow retry
    es.indices.delete(index=names[-1])
    run(stack, f"{run_id}-publish", job, SPARK_DRIVER_MEMORY="3g")

    runtime.handoff(run_id, info["cutoff"])
    es.update(index="batch-runs", id=run_id, doc={"status": "success"}, refresh=True)
    state = es.get(index="lambda-state", id="zone-demand")["_source"]
    assert datetime.fromisoformat(state["batch_cutoff"]) == datetime.fromisoformat(info["cutoff"])
    return detail + f"; chạy lại thì đổi sang cutoff {info['cutoff']}", info


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", default="2023-09-01T00:00:00", help="giờ ảo bắt đầu")
    parser.add_argument("--hours", type=int, default=12, help="số giờ ảo chạy trước recompute")
    parser.add_argument("--speedup", type=float, default=60)
    parser.add_argument("--history", default="2023-08", help="tháng lịch sử nạp vào bronze")
    parser.add_argument("--dataset-dir", type=Path, help="mặc định dataset/sample/parquet nếu có")
    parser.add_argument("--settle-hours", type=float, default=2, help="độ trễ archive S4, giờ ảo")
    parser.add_argument("--es-heap", default="768m")
    parser.add_argument("--min-free-gb", type=float, default=8)
    parser.add_argument("--keep", action="store_true", help="giữ stack test sau khi chạy")
    args = parser.parse_args()
    if args.dataset_dir is None:
        sample = ROOT / "dataset" / "sample" / "parquet"
        args.dataset_dir = (
            sample
            if (sample / args.history.replace("-", "/")).is_dir()
            else (ROOT / "dataset" / "parquet")
        )
    if available_gb() < args.min_free_gb:
        print(f"RAM trống {available_gb():.1f} GB < {args.min_free_gb} GB, dừng.")
        return 2

    logs = Path(tempfile.mkdtemp(prefix="o7-e2e-"))
    store = logs / "sim_store"
    store.mkdir()
    live_store = ROOT / "dataset" / "sim_store"
    for name in SIM_LINKS:
        (store / name).symlink_to(live_store / name)
    env = isolated_env(args, store)
    os.environ.update(env)  # trước khi import code dự án (đọc cấu hình lúc import)
    sys.path.insert(0, str(ROOT / "src"))
    from project_config import SIM_START
    from taxi import es as esu

    print(f"log và kho simulator: {logs}", flush=True)
    stack, results = Stack(env, logs), []

    def part(name: str, fn, *fargs):
        try:
            out = fn(*fargs)
            detail, extra = out if isinstance(out, tuple) else (out, None)
            results.append((name, True, detail))
            print(f"PASS {name}: {detail}", flush=True)
            return extra
        except Exception as exc:  # ghi lại rồi chạy tiếp các phần khác
            results.append((name, False, f"{type(exc).__name__}: {exc}"))
            print(f"FAIL {name}: {type(exc).__name__}: {exc}", flush=True)
            return None

    start = datetime.fromisoformat(args.start)
    sim_start = datetime.fromisoformat(SIM_START)
    hour = 3600 / args.speedup  # giây thật mỗi giờ ảo
    try:
        stack.up()
        run(stack, "bronze", [PY, "-m", "taxi.jobs.upload_bronze", "--start", args.history])
        # B5 cần thời tiết, ngày lễ, tâm zone trên Silo (dùng cache local, không gọi mạng)
        run(stack, "x1-reference", [PY, "-m", "taxi.jobs.x1_external"])
        run(stack, "x2-zones", [PY, "-m", "taxi.jobs.x2_zones"])
        uvicorn = [PY, "-m", "uvicorn", "--host", "127.0.0.1", "--port"]
        stack.start("simulator", [*uvicorn, str(PORTS["sim"]), "simulator.app:app"])
        stack.start("api", [*uvicorn, str(PORTS["api"]), "serving.api:app"])
        wait_for("simulator", lambda: _ok(env["SIM_URL"] + "/health"), stack, 60, 1)
        stack.start("crawler", [PY, "-m", "crawler.main"])
        stack.start("stream", [PY, "-m", "taxi.jobs.stream"], memory="3G", SPARK_DRIVER_MEMORY="2g")
        es = esu.client()
        api = env["QUERY_API_URL"]
        cut1 = start + timedelta(hours=args.hours // 2)
        cut2 = cut1 + timedelta(hours=3)
        wait_clock(stack, start + timedelta(hours=args.hours), args.hours * hour * 3 + 600)
        wait_for(
            "speed layer bắt kịp",
            lambda: _latest_window(es) >= cut1 + timedelta(hours=3),
            stack,
            30 * hour + 600,
        )
        inject_stale(es, cut1.replace(tzinfo=NY))
        first = recompute(stack, "o7-r1", cut1)
        horizon = first["silver_started"] - timedelta(hours=args.settle_hours)
        truth = read_truth(store)
        part("(a) alias/API khớp quanh cutoff 1", check_a, es, api, sim_start, cut1)
        part("(b) bản sửa đến muộn (C7) lần 1", check_b, truth, sim_start, cut1, horizon)
        part("(c) dọn real-time cũ", check_c, es, cut1.replace(tzinfo=NY))
        wait_clock(stack, cut2 + timedelta(hours=6), 12 * hour + 600)
        second = part("(d) recompute lỗi giữa chừng", check_d, stack, es, api, "o7-r2", cut2)
        if second:
            horizon = second["silver_started"] - timedelta(hours=args.settle_hours)
            part("(a) alias/API khớp quanh cutoff 2", check_a, es, api, sim_start, cut2)
            part("(b) bản sửa đến muộn (C7) lần 2", check_b, truth, sim_start, cut2, horizon)
        stack.alive()
    except Exception as exc:
        results.append(("chạy stack test", False, f"{type(exc).__name__}: {exc}"))
        print(f"FAIL chạy stack test: {exc}", flush=True)
    finally:
        if args.keep:
            stack.stop()
            print(f"giữ stack `{PROJECT}`; dọn: docker compose -p {PROJECT} down -v")
        else:
            stack.down()
    (logs / "result.json").write_text(json.dumps(results, ensure_ascii=False, indent=2))
    failed = [r for r in results if not r[1]]
    print(f"\nO7: {len(results) - len(failed)}/{len(results)} phần đạt; log ở {logs}")
    if not args.keep and not failed:
        shutil.rmtree(store)
    return 1 if failed or not results else 0


def _ok(url: str) -> bool:
    try:
        return requests.get(url, timeout=5).ok
    except requests.RequestException:
        return False


def _latest_window(es) -> datetime:
    if not es.indices.exists(index="realtime-zone-demand"):
        return datetime.min
    res = es.search(
        index="realtime-zone-demand",
        size=0,
        query={"term": {"grain": "1h"}},
        aggs={"m": {"max": {"field": "window_start"}}},
    )
    value = res["aggregations"]["m"].get("value_as_string")
    if not value:
        return datetime.min
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(NY).replace(tzinfo=None)


if __name__ == "__main__":
    sys.exit(main())
