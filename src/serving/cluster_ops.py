"""Thao tác thêm/gỡ/triển khai lại máy: lưu trong SQLite, chạy nền qua SSH, log đọc dần từ UI.

Chính sách:
- Đồng bộ code: master đóng gói các thư mục cần cho deploy (SYNC_PATHS) thành tar.gz rồi giải nén
  vào `CLUSTER_REMOTE_DIR` trên máy đích qua chính kênh SSH (không cần git/rsync trên máy phụ).
- `.env.cluster` của mỗi máy do `cluster_plan.render_env` sinh. Sau khi tập máy đổi (thêm/gỡ thành
  công), master render lại cho từng máy phụ khác; máy nào nội dung đổi thì ghi đè file và chạy
  `deploy.sh up <vai trò>` (compose chỉ tạo lại container có cấu hình đổi). Việc này cần khoá SSH
  (`CLUSTER_SSH_KEY`); thiếu khoá hoặc lỗi thì máy đó bị đánh dấu `stale` để triển khai lại tay.
  Master chỉ tham gia kế hoạch khi đặt `CLUSTER_MASTER_ROLES` và không được đẩy qua SSH:
  file render cho master ghi ra `CLUSTER_MASTER_ENV_PATH` nếu đặt.
- `.env` (mật khẩu dịch vụ) chép từ master (`CLUSTER_DOTENV`, mặc định <repo>/.env) qua SSH,
  quyền 600; không bao giờ ghi vào SQLite hay log.
"""

from __future__ import annotations

import hashlib
import importlib
import io
import json
import os
import shlex
import sqlite3
import tarfile
import threading
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from pydantic import SecretStr

from serving import cluster_ssh
from serving.cluster_ssh import Credentials, SSHProbeError, quote_all

SYNC_PATHS = (
    "Makefile",
    "pyproject.toml",
    "requirements.txt",
    "airflow",
    "conf",
    "docker",
    "kibana",
    "scripts",
    "src",
)
ACTIVE = ("queued", "running")
SCHEMA = """
CREATE TABLE IF NOT EXISTS operations (
    id TEXT PRIMARY KEY,
    node_id TEXT NOT NULL,
    hostname TEXT NOT NULL,
    kind TEXT NOT NULL,
    state TEXT NOT NULL,
    created_at TEXT NOT NULL,
    started_at TEXT,
    ended_at TEXT,
    error TEXT
);
CREATE TABLE IF NOT EXISTS operation_logs (
    operation_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    at TEXT NOT NULL,
    line TEXT NOT NULL,
    PRIMARY KEY (operation_id, seq)
);
"""
# mật khẩu SSH theo operation id, chỉ trong bộ nhớ, xoá ngay khi luồng nền lấy ra
_SECRETS: dict[str, SecretStr] = {}
_SECRETS_LOCK = threading.Lock()


class PlanUnavailableError(Exception):
    """Chưa có module cluster_plan."""


def plan():
    """Nạp `serving.cluster_plan` lúc cần, để nhánh này chạy được khi module chưa merge."""
    try:
        return importlib.import_module("serving.cluster_plan")
    except ImportError as exc:
        raise PlanUnavailableError("Chưa có serving.cluster_plan trên máy master.") from exc


def now() -> str:
    return datetime.now(UTC).isoformat()


@contextmanager
def connect(path: Path):
    """Kết nối autocommit, mỗi câu lệnh là một transaction."""
    with closing(sqlite3.connect(path, timeout=10, isolation_level=None)) as db:
        db.row_factory = sqlite3.Row
        yield db


def ssh_key_path() -> str | None:
    path = os.environ.get("CLUSTER_SSH_KEY")
    return path if path and Path(path).is_file() else None


def remote_dir() -> str:
    return os.environ.get("CLUSTER_REMOTE_DIR", "nyc-taxi-analytics")


def repo_dir() -> Path:
    return Path(os.environ.get("CLUSTER_REPO_DIR", Path(__file__).resolve().parents[2]))


def dotenv_path() -> Path:
    return Path(os.environ.get("CLUSTER_DOTENV", repo_dir() / ".env"))


def repo_archive(root: Path) -> bytes:
    """Gói các đường dẫn cần cho deploy, bỏ cache Python."""
    buffer = io.BytesIO()

    def keep(info: tarfile.TarInfo):
        name = Path(info.name).name
        return None if name == "__pycache__" or name.endswith(".pyc") else info

    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        for name in SYNC_PATHS:
            if (root / name).exists():
                tar.add(root / name, arcname=name, filter=keep)
    return buffer.getvalue()


def init(db: sqlite3.Connection) -> None:
    db.executescript(SCHEMA)
    # luồng nền chết theo tiến trình cũ: đánh dấu lỗi để thử lại được
    stale = db.execute("SELECT id, node_id FROM operations WHERE state IN ('queued', 'running')")
    for row in stale.fetchall():
        db.execute(
            "UPDATE operations SET state = 'failed', ended_at = ?, error = ? WHERE id = ?",
            (now(), "Bị gián đoạn do web quản lý khởi động lại.", row["id"]),
        )
        db.execute("UPDATE nodes SET state = 'failed' WHERE id = ?", (row["node_id"],))


def operation_row(db: sqlite3.Connection, op_id: str) -> dict | None:
    row = db.execute("SELECT * FROM operations WHERE id = ?", (op_id,)).fetchone()
    return dict(row) if row else None


def list_operations(db: sqlite3.Connection, limit: int = 30) -> list[dict]:
    rows = db.execute("SELECT * FROM operations ORDER BY created_at DESC LIMIT ?", (limit,))
    return [dict(row) for row in rows]


def read_log(db: sqlite3.Connection, op_id: str, since: int) -> list[dict]:
    rows = db.execute(
        "SELECT seq, at, line FROM operation_logs WHERE operation_id = ? AND seq > ? ORDER BY seq",
        (op_id, since),
    )
    return [dict(row) for row in rows]


def create(db: sqlite3.Connection, node_id: str, hostname: str, kind: str) -> str:
    """Tạo operation trong transaction của caller; từ chối nếu máy đang có thao tác khác."""
    busy = db.execute(
        "SELECT 1 FROM operations WHERE node_id = ? AND state IN ('queued', 'running')",
        (node_id,),
    ).fetchone()
    if busy:
        raise OperationBusyError
    op_id = str(uuid4())
    db.execute(
        "INSERT INTO operations (id, node_id, hostname, kind, state, created_at) "
        "VALUES (?, ?, ?, ?, 'queued', ?)",
        (op_id, node_id, hostname, kind, now()),
    )
    return op_id


class OperationBusyError(Exception):
    """Máy đang có thao tác chưa xong."""


def start(path: Path, op_id: str, password: SecretStr | None, master: dict) -> threading.Thread:
    if password is not None:
        with _SECRETS_LOCK:
            _SECRETS[op_id] = password
    thread = threading.Thread(
        target=Runner(path, op_id, master).run, name=f"op-{op_id[:8]}", daemon=True
    )
    thread.start()
    return thread


class StepFailedError(Exception):
    """Một bước thất bại, thông điệp hiển thị cho người dùng."""


class Runner:
    def __init__(self, path: Path, op_id: str, master: dict) -> None:
        self.path = path
        self.op_id = op_id
        self.master = master
        self.seq = 0

    def log(self, line: str) -> None:
        self.seq += 1
        with connect(self.path) as db:
            db.execute(
                "INSERT INTO operation_logs VALUES (?, ?, ?, ?)",
                (self.op_id, self.seq, now(), line[:2000]),
            )

    def set_op(self, **fields) -> None:
        columns = ", ".join(f"{key} = ?" for key in fields)
        with connect(self.path) as db:
            db.execute(
                f"UPDATE operations SET {columns} WHERE id = ?", (*fields.values(), self.op_id)
            )

    def set_node(self, node_id: str, **fields) -> None:
        columns = ", ".join(f"{key} = ?" for key in fields)
        with connect(self.path) as db:
            db.execute(f"UPDATE nodes SET {columns} WHERE id = ?", (*fields.values(), node_id))

    def nodes(self) -> list[dict]:
        with connect(self.path) as db:
            rows = db.execute("SELECT * FROM nodes ORDER BY registered_at").fetchall()
        workers = [node_dict(row) for row in rows]
        return [self.master, *workers] if self.master else workers

    def run(self) -> None:
        with _SECRETS_LOCK:
            password = _SECRETS.pop(self.op_id, None)
        with connect(self.path) as db:
            op = operation_row(db, self.op_id)
        node = next((n for n in self.nodes() if n["id"] == op["node_id"]), None)
        self.set_op(state="running", started_at=now())
        try:
            if node is None:
                raise StepFailedError("Máy không còn trong danh bạ.")
            creds = credentials(node, password)
            if op["kind"] == "remove":
                self.set_node(node["id"], state="removing")
                self.remove(node, creds)
            else:
                self.set_node(node["id"], state="deploying")
                self.deploy(node, creds)
        except (StepFailedError, SSHProbeError, PlanUnavailableError) as exc:
            self.fail(node, str(getattr(exc, "detail", exc)))
        except Exception as exc:  # lỗi bất ngờ vẫn phải để lại trạng thái nhất quán
            self.fail(node, f"{type(exc).__name__}: {exc}")
        else:
            self.log("Hoàn tất.")
            self.set_op(state="succeeded", ended_at=now())

    def fail(self, node: dict | None, message: str) -> None:
        self.log("LỖI: " + message)
        if node is not None:
            self.set_node(node["id"], state="failed")
        self.set_op(state="failed", ended_at=now(), error=message[:500])

    def remote(self, transport, words: list[str], label: str) -> None:
        command = f"cd {shlex.quote(remote_dir())} && " + quote_all(words)
        self.log(f"$ {' '.join(words)}")
        code = cluster_ssh.run_command(transport, command, self.log)
        if code != 0:
            raise StepFailedError(f"{label} thất bại (exit {code}).")

    def push_dotenv(self, transport) -> None:
        """Chép .env (mật khẩu dịch vụ) của master qua kênh SSH; không ghi nội dung ra log/DB."""
        source = dotenv_path()
        if not source.is_file():
            raise StepFailedError(f"Master không có {source}; deploy.sh cần .env trên máy đích.")
        target = shlex.quote(remote_dir() + "/.env")
        self.log("Chép .env từ master (quyền 600)…")
        code = cluster_ssh.run_command(
            transport, f"umask 077 && cat > {target}", self.log, stdin=source.read_bytes()
        )
        if code != 0:
            raise StepFailedError("Không ghi được .env.")

    def push_env(self, transport, text: str) -> None:
        target = shlex.quote(remote_dir() + "/.env.cluster")
        code = cluster_ssh.run_command(
            transport, f"umask 077 && cat > {target}", self.log, stdin=text.encode()
        )
        if code != 0:
            raise StepFailedError("Không ghi được .env.cluster.")

    def install_key(self, transport, creds: Credentials) -> None:
        """Vào bằng mật khẩu mà master có khoá: cài public key để lần sau tự động."""
        pub = Path(creds.key_path + ".pub") if creds.key_path else None
        if not creds.password or pub is None or not pub.is_file():
            return
        line = pub.read_text(encoding="utf-8").strip()
        command = (
            "umask 077 && mkdir -p ~/.ssh && touch ~/.ssh/authorized_keys && "
            f"(grep -qxF {shlex.quote(line)} ~/.ssh/authorized_keys || "
            f"echo {shlex.quote(line)} >> ~/.ssh/authorized_keys)"
        )
        if cluster_ssh.run_command(transport, command, self.log) == 0:
            self.log("Đã cài public key của master vào ~/.ssh/authorized_keys.")

    def deploy(self, node: dict, creds: Credentials) -> None:
        cluster_plan = plan()
        roles = list(cluster_plan.deploy_order(node["roles"]))
        env = cluster_plan.render_env(self.nodes(), node)
        self.log(f"Kết nối SSH tới {node['hostname']} ({node['address']})…")
        with cluster_ssh.open_shell(node["address"], creds) as transport:
            self.install_key(transport, creds)
            archive = repo_archive(repo_dir())
            self.log(f"Đồng bộ code ({len(archive) // 1024} KiB) vào ~/{remote_dir()}…")
            dest = shlex.quote(remote_dir())
            code = cluster_ssh.run_command(
                transport, f"mkdir -p {dest} && tar -xzf - -C {dest}", self.log, stdin=archive
            )
            if code != 0:
                raise StepFailedError("Đồng bộ code thất bại.")
            self.push_dotenv(transport)
            self.log("Ghi .env.cluster…")
            self.push_env(transport, env)
            self.remote(transport, ["bash", "scripts/deploy.sh", "up", *roles], "deploy.sh up")
        self.set_node(node["id"], state="active", deployed=1, env_digest=digest(env))
        self.sync_peers(exclude=node["id"])

    def remove(self, node: dict, creds: Credentials) -> None:
        cluster_plan = plan()
        roles = list(cluster_plan.remove_order(node["roles"]))
        self.log(f"Kết nối SSH tới {node['hostname']} ({node['address']})…")
        with cluster_ssh.open_shell(node["address"], creds) as transport:
            self.remote(
                transport, ["bash", "scripts/deploy.sh", "drain", *roles], "deploy.sh drain"
            )
            self.remote(transport, ["bash", "scripts/deploy.sh", "down", *roles], "deploy.sh down")
        # chỉ xoá khỏi danh bạ sau khi máy đã gỡ xong dịch vụ
        with connect(self.path) as db:
            db.execute("DELETE FROM nodes WHERE id = ?", (node["id"],))
        self.log(f"Đã xoá {node['hostname']} khỏi danh bạ.")
        self.sync_peers(exclude=node["id"])

    def sync_peers(self, exclude: str) -> None:
        """Render lại .env.cluster cho máy khác; máy nào đổi thì đẩy file và `deploy.sh up`."""
        cluster_plan = plan()
        nodes = self.nodes()
        for peer in nodes:
            if peer["id"] == exclude:
                continue
            env = cluster_plan.render_env(nodes, peer)
            if peer["id"] == "master":
                target = os.environ.get("CLUSTER_MASTER_ENV_PATH")
                if target:
                    Path(target).write_text(env, encoding="utf-8")
                    self.log(f"master: đã ghi {target}; chạy deploy.sh up trên master nếu cần.")
                continue
            if peer.get("env_digest") == digest(env) or peer["state"] in ("deploying", "removing"):
                continue
            self.log(f"{peer['hostname']}: cấu hình cụm đổi, cập nhật .env.cluster…")
            try:
                if not ssh_key_path() or not peer.get("ssh"):
                    raise StepFailedError("chưa có khoá SSH (CLUSTER_SSH_KEY) để cập nhật tự động")
                with cluster_ssh.open_shell(peer["address"], credentials(peer, None)) as transport:
                    self.push_env(transport, env)
                    roles = list(cluster_plan.deploy_order(peer["roles"]))
                    self.remote(
                        transport, ["bash", "scripts/deploy.sh", "up", *roles], "deploy.sh up"
                    )
                self.set_node(peer["id"], env_digest=digest(env), state="active")
            except (StepFailedError, SSHProbeError) as exc:
                self.log(
                    f"CẢNH BÁO {peer['hostname']}: {getattr(exc, 'detail', exc)}; "
                    "cần triển khai lại."
                )
                self.set_node(peer["id"], state="stale")


def digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def node_dict(row: sqlite3.Row) -> dict:
    """Dạng dict truyền cho cluster_plan và runner."""
    profile = json.loads(row["resource_profile"]) if row["resource_profile"] else None
    return {
        "id": row["id"],
        "kind": "worker",
        "hostname": row["hostname"],
        "address": row["address"],
        "roles": json.loads(row["roles"]),
        "state": row["state"],
        "deployed": bool(row["deployed"]),
        "kafka_node_id": row["kafka_node_id"],
        "env_digest": row["env_digest"],
        "budget": profile and profile["budget"],
        "ssh": profile and {k: profile[k] for k in ("username", "port", "fingerprint")},
    }


def credentials(node: dict, password: SecretStr | None) -> Credentials:
    ssh = node.get("ssh")
    if not ssh:
        raise StepFailedError("Máy chưa có hồ sơ SSH (fingerprint, username). Hãy đăng ký lại.")
    key = ssh_key_path()
    if key is None and password is None:
        raise StepFailedError("Cần mật khẩu SSH hoặc khoá CLUSTER_SSH_KEY.")
    return Credentials(**ssh, key_path=key, password=password)
