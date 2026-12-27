"""Web quản lý cụm tĩnh: tổng quan dịch vụ, máy từ conf/cluster.yaml, bật/tắt vai trò qua SSH.

Chỉ nghe loopback. Ghi (bật/tắt) phải cùng origin; SSH dùng known_hosts đã pin bởi
`scripts/cluster.sh push`. Log thao tác giữ trong bộ nhớ (mất khi khởi động lại).
"""

from __future__ import annotations

import json
import os
import threading
from collections import deque
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.middleware.trustedhost import TrustedHostMiddleware

from serving import cluster_plan, cluster_ssh
from serving.cluster_health import Targets, overview

ROLE_LABELS = {
    "kafka": "Kafka broker",
    "elasticsearch": "Elasticsearch",
    "kibana": "Kibana",
    "logs": "Central logs (Fluent Bit)",
    "spark": "Spark worker",
    "airflow": "Airflow + Spark master",
    "simulator": "Simulator",
    "crawler": "Crawler",
    "stream": "Spark Streaming",
    "alerts": "Anomaly alerts",
    "forecast": "Forecast",
    "serving": "Serving API",
}
ACTIONS = {"start": "up", "stop": "down"}
ASSETS = Path(__file__).parent / "static" / "cluster"
MAX_OPS = 50
MAX_LOG = 500


def now() -> str:
    return datetime.now(UTC).isoformat()


class Operations:
    """Log thao tác trong bộ nhớ; mỗi máy một thao tác một lúc."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.items: deque[dict] = deque(maxlen=MAX_OPS)

    def start(self, node: dict, role: str, action: str) -> dict:
        with self.lock:
            if any(
                op["hostname"] == node["hostname"] and op["state"] == "running" for op in self.items
            ):
                raise HTTPException(
                    409, f"{node['hostname']} already has an operation in progress."
                )
            op = {
                "id": str(uuid4()),
                "hostname": node["hostname"],
                "role": role,
                "action": action,
                "state": "running",
                "created_at": now(),
                "ended_at": None,
                "log": [],
            }
            self.items.appendleft(op)
        threading.Thread(target=self.run, args=(op, node["address"]), daemon=True).start()
        return op

    def run(self, op: dict, address: str) -> None:
        def log(line: str) -> None:
            with self.lock:
                if len(op["log"]) < MAX_LOG:
                    op["log"].append({"seq": len(op["log"]) + 1, "at": now(), "line": line[:2000]})

        command = cluster_ssh.deploy_command(ACTIONS[op["action"]], [op["role"]])
        log(f"$ {command}")
        try:
            code = cluster_ssh.run(address, command, log)
            state = "succeeded" if code == 0 else "failed"
            if code:
                log(f"ERROR: deploy.sh exited with code {code}")
        except cluster_ssh.SSHError as exc:
            log(f"ERROR: {exc}")
            state = "failed"
        with self.lock:
            op.update(state=state, ended_at=now())

    def get(self, op_id: str) -> dict | None:
        with self.lock:
            return next(
                (dict(op, log=list(op["log"])) for op in self.items if op["id"] == op_id), None
            )

    def summary(self) -> list[dict]:
        with self.lock:
            return [{k: v for k, v in op.items() if k != "log"} for op in self.items]


@asynccontextmanager
async def lifespan(application: FastAPI):
    cfg = cluster_plan.load(os.environ.get("CLUSTER_CONFIG", "conf/cluster.yaml"))
    application.state.cfg = cfg
    application.state.targets = Targets.from_env(**cluster_plan.targets(cfg))
    application.state.ops = Operations()
    yield


app = FastAPI(
    title="NYC Taxi Cluster Console",
    lifespan=lifespan,
    docs_url=None,
    redoc_url=None,
    openapi_url=None,
)
app.add_middleware(TrustedHostMiddleware, allowed_hosts=["localhost", "127.0.0.1"])
app.mount("/assets", StaticFiles(directory=ASSETS), name="cluster-assets")


@app.middleware("http")
async def protect_writes(request: Request, call_next):
    if request.method in {"POST", "PUT", "DELETE"}:
        origin = request.headers.get("origin")
        if origin is not None and origin != f"{request.url.scheme}://{request.url.netloc}":
            return JSONResponse({"detail": "Requests must come from the cluster console."}, 403)
    return await call_next(request)


@app.get("/", include_in_schema=False)
def page():
    return FileResponse(
        ASSETS.parent / "cluster.html",
        headers={
            "Cache-Control": "no-cache",
            "Content-Security-Policy": (
                "default-src 'self'; frame-ancestors 'none'; base-uri 'none'"
            ),
        },
    )


@app.get("/api/overview")
def get_overview(request: Request) -> dict:
    return overview(request.app.state.targets)


def public(node: dict) -> dict:
    return {
        "hostname": node["hostname"],
        "address": node["address"],
        "kafka_node_id": node.get("kafka_node_id"),
        "roles": cluster_plan.deploy_order(node["roles"]),
    }


@app.get("/api/nodes")
def list_nodes(request: Request) -> dict:
    return {
        "roles": ROLE_LABELS,
        "nodes": [public(node) for node in request.app.state.cfg["nodes"]],
    }


def node_or_404(request: Request, hostname: str) -> dict:
    try:
        return cluster_plan.find_node(request.app.state.cfg, hostname)
    except KeyError as exc:
        raise HTTPException(404, "Node not found.") from exc


@app.post("/api/nodes/{hostname}/status")
def node_status(hostname: str, request: Request) -> dict:
    """Trạng thái từng vai trò qua `deploy.sh status` trên máy."""
    node = node_or_404(request, hostname)
    lines: list[str] = []
    roles = cluster_plan.deploy_order(node["roles"])
    try:
        code = cluster_ssh.run(
            node["address"], cluster_ssh.deploy_command("status", roles), lines.append, timeout=30
        )
    except cluster_ssh.SSHError as exc:
        return {"checked_at": now(), "error": str(exc), "checks": []}
    checks = []
    for line in lines:
        try:
            item = json.loads(line)
            checks.append({k: str(item[k]) for k in ("role", "state", "detail")})
        except (ValueError, KeyError, TypeError):
            continue
    error = None if code == 0 else f"deploy.sh status exited with code {code}"
    return {"checked_at": now(), "error": error, "checks": checks}


@app.post("/api/nodes/{hostname}/roles/{role}/{action}", status_code=202)
def role_action(
    hostname: str, role: str, action: Literal["start", "stop"], request: Request
) -> dict:
    node = node_or_404(request, hostname)
    if role not in node["roles"]:
        raise HTTPException(422, f"{hostname} does not have the {role} role.")
    op = request.app.state.ops.start(node, role, action)
    return {"operation": op["id"]}


@app.get("/api/operations")
def get_operations(request: Request) -> list[dict]:
    return request.app.state.ops.summary()


@app.get("/api/operations/{op_id}")
def get_operation(op_id: str, request: Request, since: int = 0) -> dict:
    op = request.app.state.ops.get(op_id)
    if op is None:
        raise HTTPException(404, "Operation not found.")
    return {**op, "log": [entry for entry in op["log"] if entry["seq"] > since]}
