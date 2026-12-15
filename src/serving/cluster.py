"""Web quản lý cụm: tổng quan dịch vụ, danh bạ máy, thêm/gỡ máy qua SSH. Chỉ mở loopback."""

from __future__ import annotations

import json
import os
import re
import shlex
import socket
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, closing, contextmanager
from datetime import UTC, datetime, timedelta
from ipaddress import ip_address, ip_network
from pathlib import Path
from typing import Annotated, Literal
from uuid import UUID, uuid4

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field, SecretStr, ValidationError, field_validator
from starlette.middleware.trustedhost import TrustedHostMiddleware

from serving import cluster_ops as ops
from serving.cluster_health import Targets, overview
from serving.cluster_ssh import (
    Credentials,
    ResourceBudget,
    ResourceProfile,
    SSHProbeError,
    SSHProfile,
    open_shell,
    quote_all,
    read_fingerprint,
    read_resources,
    run_command,
    validate_budget,
)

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
    "spark": 38081,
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


class SSHTarget(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    address: Annotated[str, Field(max_length=45)]
    port: Annotated[int, Field(ge=1, le=65535)] = 22

    @field_validator("address")
    @classmethod
    def validate_address(cls, value: str) -> str:
        return Registration.validate_address(value)


class SSHLogin(SSHTarget):
    username: Annotated[str, Field(min_length=1, max_length=128)]
    password: Annotated[SecretStr, Field(min_length=1, max_length=1024)] | None = None
    fingerprint: Annotated[str, Field(pattern=r"^SHA256:[A-Za-z0-9+/]{43}$")]


class AddNode(Registration):
    probe_id: UUID
    budget: ResourceBudget
    password: Annotated[SecretStr, Field(min_length=1, max_length=1024)] | None = None


class OperationRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    password: Annotated[SecretStr, Field(min_length=1, max_length=1024)] | None = None
    confirm: Annotated[str, Field(max_length=253)] | None = None


class ProbeResult(BaseModel):
    probe_id: UUID
    ssh: SSHProfile


class RoleCheck(BaseModel):
    role: Role
    port: int | None = None
    status: str
    detail: str | None = None
    source: Literal["ssh", "port"] = "port"


class NodeHealth(BaseModel):
    checked_at: datetime
    checks: list[RoleCheck]


NodeState = Literal["registered", "deploying", "active", "stale", "removing", "failed"]


class Node(Registration):
    kind: Literal["worker"] = "worker"
    id: UUID
    registered_at: datetime
    state: NodeState = "registered"
    heartbeat_at: datetime | None = None
    health: NodeHealth | None = None
    resource_profile: ResourceProfile | None = None
    kafka_node_id: int | None = None


class MasterNode(BaseModel):
    kind: Literal["master"] = "master"
    id: Literal["master"] = "master"
    hostname: str
    address: str | None = None
    state: Literal["active"] = "active"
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
    data = {key: value for key, value in dict(row).items() if key in Node.model_fields}
    data["roles"] = json.loads(data["roles"])
    for column in ("health", "resource_profile"):
        if data[column] is not None:
            data[column] = json.loads(data[column])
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


NODE_COLUMNS = {
    "resource_profile": "TEXT",
    "state": "TEXT NOT NULL DEFAULT 'registered'",
    "heartbeat_at": "TEXT",
    "env_digest": "TEXT",
    "deployed": "INTEGER NOT NULL DEFAULT 0",
    "kafka_node_id": "INTEGER",
}
KAFKA_MAX_KEY = "kafka_node_id_max"
KAFKA_MASTER_KEY = "kafka_node_id:master"


def meta_get(db: sqlite3.Connection, key: str) -> int | None:
    row = db.execute("SELECT value FROM cluster_meta WHERE key = ?", (key,)).fetchone()
    return None if row is None else int(row["value"])


def meta_set(db: sqlite3.Connection, key: str, value: int) -> None:
    db.execute(
        "INSERT INTO cluster_meta VALUES (?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        (key, value),
    )


def assign_kafka_ids(db: sqlite3.Connection, master: MasterNode) -> None:
    """Cấp node id Kafka cho máy kafka chưa có: max từng dùng + 1, id cũ giữ nguyên, không tái dùng.

    Registry cũ (chưa cấp id nào) giữ cách đánh số cũ: thứ tự hostname, 1..n, để không đổi node id
    của broker đã dựng.
    """
    head = master_dict(master)
    holders = []  # (khoá, hostname, id hiện có)
    if head and "kafka" in head["roles"]:
        holders.append(("master", head["hostname"], meta_get(db, KAFKA_MASTER_KEY)))
    rows = db.execute(
        "SELECT id, hostname, roles, kafka_node_id FROM nodes ORDER BY registered_at, hostname"
    )
    holders += [
        (row["id"], row["hostname"], row["kafka_node_id"])
        for row in rows
        if "kafka" in json.loads(row["roles"])
    ]
    used = meta_get(db, KAFKA_MAX_KEY)
    if used is None and all(current is None for _, _, current in holders):
        holders.sort(key=lambda h: h[1])
    used = max([used or 0, *(current or 0 for _, _, current in holders)])
    for key, _hostname, current in holders:
        if current is not None:
            continue
        used += 1
        if key == "master":
            meta_set(db, KAFKA_MASTER_KEY, used)
        else:
            db.execute("UPDATE nodes SET kafka_node_id = ? WHERE id = ?", (used, key))
    meta_set(db, KAFKA_MAX_KEY, used)


@asynccontextmanager
async def lifespan(application: FastAPI):
    path = Path(os.environ.get("CLUSTER_REGISTRY_PATH", "dataset/cluster/registry.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    with database(path) as db:
        db.execute("BEGIN IMMEDIATE")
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
        columns = {row["name"] for row in db.execute("PRAGMA table_info(nodes)")}
        for name, kind in NODE_COLUMNS.items():
            if name not in columns:
                db.execute(f"ALTER TABLE nodes ADD COLUMN {name} {kind}")
        db.execute(
            "CREATE TABLE IF NOT EXISTS cluster_meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL)"
        )
        db.execute(
            """
            CREATE TABLE IF NOT EXISTS ssh_probes (
                id TEXT PRIMARY KEY,
                address TEXT NOT NULL,
                profile TEXT NOT NULL,
                expires_at TEXT NOT NULL
            )
            """
        )
    with ops.connect(path) as db:
        ops.init(db)
    application.state.registry_path = path
    application.state.master = MasterNode(
        hostname=os.getenv("CLUSTER_MASTER_HOSTNAME", "vinlap"),
        address=os.getenv("CLUSTER_MASTER_ADDRESS") or None,
    )
    with database(path) as db:
        db.execute("BEGIN IMMEDIATE")
        assign_kafka_ids(db, application.state.master)
    application.state.targets = Targets.from_env()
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
            return JSONResponse({"detail": "Yêu cầu phải đến từ giao diện quản lý cụm."}, 403)
    return await call_next(request)


@app.exception_handler(RequestValidationError)
async def invalid_request(_request: Request, exc: RequestValidationError) -> JSONResponse:
    errors = [{key: item[key] for key in ("loc", "type", "msg")} for item in exc.errors()]
    return JSONResponse({"detail": errors}, status_code=422)


@app.exception_handler(SSHProbeError)
async def ssh_probe_error(_request: Request, exc: SSHProbeError) -> JSONResponse:
    return JSONResponse({"detail": exc.detail}, status_code=exc.status)


@app.exception_handler(ops.PlanUnavailableError)
async def plan_unavailable(_request: Request, exc: ops.PlanUnavailableError) -> JSONResponse:
    return JSONResponse({"detail": str(exc)}, status_code=503)


def login_credentials(form: SSHLogin) -> Credentials:
    key = ops.ssh_key_path()
    if key is None and form.password is None:
        raise HTTPException(422, "Nhập mật khẩu SSH (master chưa có khoá CLUSTER_SSH_KEY).")
    return Credentials(
        username=form.username,
        port=form.port,
        fingerprint=form.fingerprint,
        password=form.password,
        key_path=key,
    )


@app.post("/api/ssh/fingerprint")
def ssh_fingerprint(target: SSHTarget, request: Request) -> dict[str, str]:
    if target.address == request.app.state.master.address:
        raise HTTPException(409, "Máy master đã có trong danh sách.")
    return read_fingerprint(target.address, target.port)


@app.post("/api/ssh/resources")
def ssh_resources(form: SSHLogin, request: Request) -> ProbeResult:
    if form.address == request.app.state.master.address:
        raise HTTPException(409, "Máy master đã có trong danh sách.")
    resources = read_resources(form.address, login_credentials(form))
    profile = SSHProfile(
        username=form.username,
        port=form.port,
        fingerprint=form.fingerprint,
        resources=resources,
    )
    now = datetime.now(UTC)
    probe_id = uuid4()
    with database(request.app.state.registry_path) as db:
        db.execute("DELETE FROM ssh_probes WHERE expires_at <= ?", (now.isoformat(),))
        db.execute(
            "INSERT INTO ssh_probes VALUES (?, ?, ?, ?)",
            (
                str(probe_id),
                form.address,
                profile.model_dump_json(),
                (now + timedelta(minutes=10)).isoformat(),
            ),
        )
    return ProbeResult(probe_id=probe_id, ssh=profile)


def take_profile(db: sqlite3.Connection, form: AddNode) -> ResourceProfile:
    row = db.execute(
        "SELECT profile FROM ssh_probes WHERE id = ? AND address = ? AND expires_at > ?",
        (str(form.probe_id), form.address, datetime.now(UTC).isoformat()),
    ).fetchone()
    if row is None:
        raise HTTPException(409, "Kết quả SSH không còn hiệu lực. Hãy đọc tài nguyên lại.")
    profile = SSHProfile.model_validate_json(row["profile"])
    validate_budget(profile.resources, form.budget)
    db.execute("DELETE FROM ssh_probes WHERE id = ?", (str(form.probe_id),))
    return ResourceProfile(**profile.model_dump(), budget=form.budget)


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


@app.get("/api/config")
def get_config() -> dict:
    return {"ssh_key": ops.ssh_key_path() is not None, "remote_dir": ops.remote_dir()}


@app.get("/api/overview")
def get_overview(request: Request) -> dict:
    return overview(request.app.state.targets)


def master_dict(master: MasterNode) -> dict | None:
    """Master chỉ vào kế hoạch cụm khi khai báo vai trò cụm (CLUSTER_MASTER_ROLES)."""
    roles = [r for r in os.getenv("CLUSTER_MASTER_ROLES", "").split(",") if r.strip()]
    if not roles or master.address is None:
        return None
    return {
        **master.model_dump(mode="json"),
        "roles": [r.strip() for r in roles],
        "deployed": True,
        "env_digest": None,
        "budget": None,
        "ssh": None,
    }


def master_plan(db: sqlite3.Connection, master: MasterNode) -> dict | None:
    head = master_dict(master)
    if head and "kafka" in head["roles"]:
        head["kafka_node_id"] = meta_get(db, KAFKA_MASTER_KEY)
    return head


def plan_nodes(db: sqlite3.Connection, master: MasterNode) -> list[dict]:
    rows = db.execute("SELECT * FROM nodes ORDER BY registered_at").fetchall()
    head = master_plan(db, master)
    return [*([head] if head else []), *(ops.node_dict(row) for row in rows)]


def candidate(form: Registration, profile: ResourceProfile | None = None) -> dict:
    return {
        "id": None,
        "kind": "worker",
        "hostname": form.hostname,
        "address": form.address,
        "roles": list(form.roles),
        "state": "registered",
        "deployed": False,
        "env_digest": None,
        "budget": profile.budget.model_dump() if profile else None,
        "ssh": None,
    }


@app.get("/api/nodes")
def list_nodes(request: Request) -> list[MasterNode | Node]:
    with database(request.app.state.registry_path) as db:
        workers = [
            node_from_row(row)
            for row in db.execute("SELECT * FROM nodes ORDER BY registered_at DESC, hostname")
        ]
    return [request.app.state.master, *workers]


@app.post("/api/nodes/plan")
def plan_add(form: Registration, request: Request) -> dict[str, list[str]]:
    ensure_worker(form, request.app.state.master)
    with database(request.app.state.registry_path) as db:
        nodes = plan_nodes(db, request.app.state.master)
    return {"blocking": list(ops.plan().check_add(nodes, candidate(form)))}


def start_operation(request: Request, op_id: str, password) -> None:
    with database(request.app.state.registry_path) as db:
        master = master_plan(db, request.app.state.master)
    ops.start(request.app.state.registry_path, op_id, password, master)


@app.post("/api/nodes", status_code=202)
def add_node(form: AddNode, request: Request) -> dict:
    ensure_worker(form, request.app.state.master)
    if form.password is None and ops.ssh_key_path() is None:
        raise HTTPException(422, "Nhập mật khẩu SSH để triển khai.")
    cluster_plan = ops.plan()
    try:
        with database(request.app.state.registry_path) as db:
            db.execute("BEGIN IMMEDIATE")
            profile = take_profile(db, form)
            blocking = list(
                cluster_plan.check_add(
                    plan_nodes(db, request.app.state.master), candidate(form, profile)
                )
            )
            if blocking:
                raise HTTPException(409, {"blocking": blocking})
            node = Node(
                hostname=form.hostname,
                address=form.address,
                roles=form.roles,
                id=uuid4(),
                registered_at=datetime.now(UTC),
                state="deploying",
                resource_profile=profile,
            )
            db.execute(
                "INSERT INTO nodes (id, hostname, address, roles, registered_at, "
                "resource_profile, state) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    str(node.id),
                    node.hostname,
                    node.address,
                    json.dumps(node.roles),
                    node.registered_at.isoformat(),
                    profile.model_dump_json(),
                    node.state,
                ),
            )
            assign_kafka_ids(db, request.app.state.master)
            op_id = ops.create(db, str(node.id), node.hostname, "add")
    except sqlite3.IntegrityError as exc:
        raise identity_conflict(exc) from exc
    start_operation(request, op_id, form.password)
    return {"node": node, "operation": op_id}


def worker_or_404(db: sqlite3.Connection, node_id: str) -> sqlite3.Row:
    if node_id == "master":
        raise HTTPException(422, "Không thể thao tác trên máy master.")
    row = db.execute("SELECT * FROM nodes WHERE id = ?", (node_id,)).fetchone()
    if row is None:
        raise HTTPException(404, "Không tìm thấy máy này.")
    return row


@app.get("/api/nodes/{node_id}/plan-remove")
def plan_remove(node_id: str, request: Request) -> dict[str, list[str]]:
    with database(request.app.state.registry_path) as db:
        node = ops.node_dict(worker_or_404(db, node_id))
        nodes = plan_nodes(db, request.app.state.master)
    return {"blocking": list(ops.plan().check_remove(nodes, node))}


def queue(request: Request, node_id: str, kind: str, form: OperationRequest) -> dict:
    cluster_plan = ops.plan()
    with database(request.app.state.registry_path) as db:
        db.execute("BEGIN IMMEDIATE")
        node = ops.node_dict(worker_or_404(db, node_id))
        if kind == "remove":
            if form.confirm != node["hostname"]:
                raise HTTPException(422, "Nhập đúng hostname để xác nhận gỡ máy.")
            blocking = list(
                cluster_plan.check_remove(plan_nodes(db, request.app.state.master), node)
            )
            if blocking:
                raise HTTPException(409, {"blocking": blocking})
        try:
            op_id = ops.create(db, node_id, node["hostname"], kind)
        except ops.OperationBusyError as exc:
            raise HTTPException(409, "Máy đang có thao tác chưa xong.") from exc
        db.execute(
            "UPDATE nodes SET state = ? WHERE id = ?",
            ("removing" if kind == "remove" else "deploying", node_id),
        )
    start_operation(request, op_id, form.password)
    return {"operation": op_id}


@app.post("/api/nodes/{node_id}/redeploy", status_code=202)
def redeploy_node(node_id: str, form: OperationRequest, request: Request) -> dict:
    return queue(request, node_id, "redeploy", form)


@app.post("/api/nodes/{node_id}/decommission", status_code=202)
def decommission_node(node_id: str, form: OperationRequest, request: Request) -> dict:
    return queue(request, node_id, "remove", form)


@app.delete("/api/nodes/{node_id}", status_code=204)
def forget_node(node_id: str, confirm: str, request: Request) -> None:
    """Chỉ xoá khỏi danh bạ, không đụng máy: dùng cho máy chưa triển khai hoặc đã hỏng."""
    with database(request.app.state.registry_path) as db:
        db.execute("BEGIN IMMEDIATE")
        row = worker_or_404(db, node_id)
        if confirm != row["hostname"]:
            raise HTTPException(422, "Nhập đúng hostname để xác nhận.")
        if row["state"] not in ("registered", "failed"):
            raise HTTPException(
                409, "Chỉ xoá trực tiếp máy chưa triển khai hoặc bị lỗi; hãy gỡ máy."
            )
        busy = db.execute(
            "SELECT 1 FROM operations WHERE node_id = ? AND state IN ('queued', 'running')",
            (node_id,),
        ).fetchone()
        if busy:
            raise HTTPException(409, "Máy đang có thao tác chưa xong.")
        db.execute("DELETE FROM nodes WHERE id = ?", (node_id,))


@app.get("/api/operations")
def get_operations(request: Request) -> list[dict]:
    with ops.connect(request.app.state.registry_path) as db:
        return ops.list_operations(db)


@app.get("/api/operations/{op_id}")
def get_operation(op_id: str, request: Request, since: int = 0) -> dict:
    with ops.connect(request.app.state.registry_path) as db:
        op = ops.operation_row(db, op_id)
        if op is None:
            raise HTTPException(404, "Không tìm thấy thao tác.")
        return {**op, "log": ops.read_log(db, op_id, since)}


def probe_role(address: str, role: Role) -> RoleCheck:
    port = ROLE_PORTS.get(role)
    if port is None:
        return RoleCheck(role=role, status="unsupported")
    try:
        with socket.create_connection((address, port), timeout=2):
            return RoleCheck(role=role, port=port, status="reachable")
    except OSError:
        return RoleCheck(role=role, port=port, status="unreachable")


def ssh_status(node: dict) -> list[RoleCheck] | None:
    """Trạng thái từ `deploy.sh status` khi master có khoá SSH; None nếu không hỏi được."""
    if not ops.ssh_key_path() or not node["ssh"]:
        return None
    lines: list[str] = []
    try:
        creds = ops.credentials(node, None)
        with open_shell(node["address"], creds, deadline=20) as transport:
            command = f"cd {shlex.quote(ops.remote_dir())} && " + quote_all(
                ["bash", "scripts/deploy.sh", "status", *node["roles"]]
            )
            run_command(transport, command, lines.append, timeout=15)
    except (SSHProbeError, ops.StepFailedError):
        return None
    checks = []
    for line in lines:
        try:
            item = json.loads(line)
            checks.append(
                RoleCheck(
                    role=item["role"],
                    status=str(item["state"]),
                    detail=item.get("detail"),
                    source="ssh",
                )
            )
        except (ValueError, KeyError, TypeError, ValidationError):
            continue
    return checks or None


@app.post("/api/nodes/{node_id}/check")
def check_node(node_id: UUID, request: Request) -> Node:
    with database(request.app.state.registry_path) as db:
        row = db.execute("SELECT * FROM nodes WHERE id = ?", (str(node_id),)).fetchone()
        if row is None:
            raise HTTPException(404, "Không tìm thấy máy này.")
        node = ops.node_dict(row)

    checks = ssh_status(node)
    alive = checks is not None
    if checks is None:
        with ThreadPoolExecutor(max_workers=len(node["roles"])) as executor:
            checks = list(
                executor.map(lambda role: probe_role(node["address"], role), node["roles"])
            )
        alive = any(check.status == "reachable" for check in checks)
    health = NodeHealth(checked_at=datetime.now(UTC), checks=checks)

    with database(request.app.state.registry_path) as db:
        changed = db.execute(
            "UPDATE nodes SET health = ?, heartbeat_at = COALESCE(?, heartbeat_at) "
            "WHERE id = ? AND roles = ?",
            (
                health.model_dump_json(),
                health.checked_at.isoformat() if alive else None,
                str(node_id),
                json.dumps(node["roles"]),
            ),
        ).rowcount
        if not changed:
            raise HTTPException(409, "Đăng ký vừa thay đổi. Hãy kiểm tra lại.")
        return require_node(db, node_id)
