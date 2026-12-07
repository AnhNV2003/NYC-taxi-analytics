"""Danh bạ máy của cụm, dùng qua loopback hoặc SSH tunnel."""

from __future__ import annotations

import json
import os
import re
import socket
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, closing, contextmanager
from datetime import UTC, datetime
from ipaddress import ip_address, ip_network
from pathlib import Path
from typing import Annotated, Literal
from uuid import UUID, uuid4

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field, field_validator
from starlette.middleware.trustedhost import TrustedHostMiddleware

Role = Literal[
    "kafka",
    "elasticsearch",
    "kibana",
    "silo",
    "spark",
    "airflow",
    "simulator",
    "crawler",
    "stream",
    "alerts",
    "forecast",
    "serving",
]

ROLE_LABELS: dict[Role, str] = {
    "kafka": "Kafka broker",
    "elasticsearch": "Elasticsearch",
    "kibana": "Kibana",
    "silo": "Silo",
    "spark": "Spark worker",
    "airflow": "Airflow",
    "simulator": "Simulator",
    "crawler": "Crawler",
    "stream": "Spark Streaming",
    "alerts": "Anomaly alerts",
    "forecast": "Forecast",
    "serving": "Serving API",
}
ROLE_PORTS: dict[Role, int] = {
    "kafka": 9092,
    "elasticsearch": 9200,
    "kibana": 5601,
    "silo": 9000,
    "spark": 8081,
    "airflow": 8080,
    "simulator": 8000,
    "serving": 8001,
}
CLUSTER_NETWORKS = tuple(
    ip_network(cidr)
    for cidr in ("100.64.0.0/10", "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7")
)
HOST_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
ASSETS = Path(__file__).parent / "static" / "cluster"


class Registration(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    hostname: Annotated[str, Field(min_length=1, max_length=253)]
    address: Annotated[str, Field(max_length=45)]
    roles: Annotated[list[Role], Field(min_length=1, max_length=len(ROLE_LABELS))]

    @field_validator("hostname")
    @classmethod
    def validate_hostname(cls, value: str) -> str:
        value = value.lower()
        if any(not HOST_LABEL.fullmatch(label) for label in value.split(".")):
            raise ValueError("Hostname chỉ gồm chữ cái, chữ số, dấu gạch ngang và dấu chấm.")
        return value

    @field_validator("address")
    @classmethod
    def validate_address(cls, value: str) -> str:
        try:
            address = ip_address(value)
        except ValueError as exc:
            raise ValueError("Nhập địa chỉ IPv4 hoặc IPv6 hợp lệ.") from exc
        address = getattr(address, "ipv4_mapped", None) or address
        if "%" in value or not any(address in network for network in CLUSTER_NETWORKS):
            raise ValueError("Nhập IP Tailscale hoặc IP nội bộ.")
        return str(address)

    @field_validator("roles")
    @classmethod
    def normalize_roles(cls, values: list[Role]) -> list[Role]:
        return [role for role in ROLE_LABELS if role in values]


class RoleCheck(BaseModel):
    role: Role
    port: int | None
    status: Literal["reachable", "unreachable", "unsupported"]


class NodeHealth(BaseModel):
    checked_at: datetime
    checks: list[RoleCheck]


class Node(Registration):
    kind: Literal["worker"] = "worker"
    id: UUID
    registered_at: datetime
    health: NodeHealth | None = None


class MasterNode(BaseModel):
    kind: Literal["master"] = "master"
    id: Literal["master"] = "master"
    hostname: str
    address: str | None = None
    roles: list[Role] = Field(default_factory=lambda: list(ROLE_LABELS))

    @field_validator("hostname")
    @classmethod
    def validate_hostname(cls, value: str) -> str:
        return Registration.validate_hostname(value.strip())

    @field_validator("address")
    @classmethod
    def validate_address(cls, value: str | None) -> str | None:
        return Registration.validate_address(value.strip()) if value else None


def ensure_worker(form: Registration, master: MasterNode) -> None:
    if form.hostname == master.hostname or form.address == master.address:
        raise HTTPException(409, "Máy master đã có trong danh sách.")


@contextmanager
def database(path: Path):
    with closing(sqlite3.connect(path, timeout=10)) as db:
        db.row_factory = sqlite3.Row
        with db:
            yield db


def node_from_row(row: sqlite3.Row) -> Node:
    data = dict(row)
    data["roles"] = json.loads(data["roles"])
    if data["health"] is not None:
        data["health"] = json.loads(data["health"])
    return Node.model_validate(data)


def require_node(db: sqlite3.Connection, node_id: UUID) -> Node:
    row = db.execute("SELECT * FROM nodes WHERE id = ?", (str(node_id),)).fetchone()
    if row is None:
        raise HTTPException(404, "Không tìm thấy máy này.")
    return node_from_row(row)


def identity_conflict(exc: sqlite3.IntegrityError) -> HTTPException:
    if "nodes.hostname" in str(exc):
        return HTTPException(409, "Hostname này đã được đăng ký.")
    if "nodes.address" in str(exc):
        return HTTPException(409, "Địa chỉ IP này đã được đăng ký.")
    return HTTPException(500, "Không thể lưu đăng ký.")


@asynccontextmanager
async def lifespan(application: FastAPI):
    path = Path(os.environ.get("CLUSTER_REGISTRY_PATH", "dataset/cluster/registry.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    with database(path) as db:
        db.execute(
            """
            CREATE TABLE IF NOT EXISTS nodes (
                id TEXT PRIMARY KEY,
                hostname TEXT NOT NULL UNIQUE,
                address TEXT NOT NULL UNIQUE,
                roles TEXT NOT NULL,
                registered_at TEXT NOT NULL,
                health TEXT
            )
            """
        )
    application.state.registry_path = path
    application.state.master = MasterNode(
        hostname=os.getenv("CLUSTER_MASTER_HOSTNAME", "vinlap"),
        address=os.getenv("CLUSTER_MASTER_ADDRESS") or None,
    )
    yield


app = FastAPI(
    title="NYC Taxi Cluster Registry",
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
            return JSONResponse({"detail": "Yêu cầu phải đến từ giao diện quản lý cụm."}, 403)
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


@app.get("/api/roles")
def list_roles() -> dict[Role, str]:
    return ROLE_LABELS


@app.get("/api/nodes")
def list_nodes(request: Request) -> list[MasterNode | Node]:
    with database(request.app.state.registry_path) as db:
        workers = [
            node_from_row(row)
            for row in db.execute("SELECT * FROM nodes ORDER BY registered_at DESC, hostname")
        ]
    return [request.app.state.master, *workers]


@app.post("/api/nodes", status_code=201)
def register_node(form: Registration, request: Request) -> Node:
    ensure_worker(form, request.app.state.master)
    node = Node(**form.model_dump(), id=uuid4(), registered_at=datetime.now(UTC))
    try:
        with database(request.app.state.registry_path) as db:
            db.execute(
                "INSERT INTO nodes (id, hostname, address, roles, registered_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (
                    str(node.id),
                    node.hostname,
                    node.address,
                    json.dumps(node.roles),
                    node.registered_at.isoformat(),
                ),
            )
    except sqlite3.IntegrityError as exc:
        raise identity_conflict(exc) from exc
    return node


@app.put("/api/nodes/{node_id}")
def update_node(node_id: UUID, form: Registration, request: Request) -> Node:
    ensure_worker(form, request.app.state.master)
    try:
        with database(request.app.state.registry_path) as db:
            db.execute(
                "UPDATE nodes SET hostname = ?, address = ?, roles = ?, health = NULL WHERE id = ?",
                (form.hostname, form.address, json.dumps(form.roles), str(node_id)),
            )
            return require_node(db, node_id)
    except sqlite3.IntegrityError as exc:
        raise identity_conflict(exc) from exc


@app.delete("/api/nodes/{node_id}", status_code=204)
def delete_node(node_id: UUID, request: Request) -> None:
    with database(request.app.state.registry_path) as db:
        if not db.execute("DELETE FROM nodes WHERE id = ?", (str(node_id),)).rowcount:
            raise HTTPException(404, "Không tìm thấy máy này.")


def probe_role(address: str, role: Role) -> RoleCheck:
    port = ROLE_PORTS.get(role)
    if port is None:
        return RoleCheck(role=role, port=None, status="unsupported")
    try:
        with socket.create_connection((address, port), timeout=2):
            return RoleCheck(role=role, port=port, status="reachable")
    except OSError:
        return RoleCheck(role=role, port=port, status="unreachable")


@app.post("/api/nodes/{node_id}/check")
def check_node(node_id: UUID, request: Request) -> Node:
    with database(request.app.state.registry_path) as db:
        node = require_node(db, node_id)

    with ThreadPoolExecutor(max_workers=len(node.roles)) as executor:
        checks = list(executor.map(lambda role: probe_role(node.address, role), node.roles))
    health = NodeHealth(checked_at=datetime.now(UTC), checks=checks)

    with database(request.app.state.registry_path) as db:
        changed = db.execute(
            "UPDATE nodes SET health = ? "
            "WHERE id = ? AND hostname = ? AND address = ? AND roles = ?",
            (
                health.model_dump_json(),
                str(node_id),
                node.hostname,
                node.address,
                json.dumps(node.roles),
            ),
        ).rowcount
        result = require_node(db, node_id)
        if not changed:
            raise HTTPException(409, "Đăng ký vừa thay đổi. Hãy kiểm tra lại.")
        return result
