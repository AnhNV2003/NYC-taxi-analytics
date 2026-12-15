import gzip
import sys
import threading
import time
import types
from contextlib import contextmanager, nullcontext
from sqlite3 import connect
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from serving import cluster_plan as real_plan
from serving import cluster_ssh
from serving.cluster import app
from serving.cluster_ssh import parse_resources

WORKER = {"hostname": "Spark-01", "address": "100.64.0.12", "roles": ["spark", "kafka"]}
FINGERPRINT = "SHA256:" + "A" * 43
SECRET = "fixture-only-password"
SAMPLE = parse_resources(
    """8
cpu 100 0 30 900 20 0 0 0 0 0
cpu 110 0 40 980 20 0 0 0 0 0
MemTotal: 16777216 kB
MemAvailable: 8388608 kB
1B-blocks Used Avail Mounted on
107374182400 53687091200 53687091200 /
214748364800 107374182400 107374182400 /data pool
10737418240 1073741824 9663676416 /boot/efi
"""
)
BUDGET = {"cpu_cores": 2, "memory_mib": 2048, "disk_gib": 12, "disk_mount": "/data pool"}


def fake_plan():
    """cluster_plan giả: env liệt kê peer, chặn theo tên, thứ tự vai trò theo bảng chữ cái."""
    module = types.ModuleType("serving.cluster_plan")
    module.render_env = lambda nodes, node: (
        f"SELF={node['hostname']}\nPEERS={','.join(sorted(n['hostname'] for n in nodes))}\n"
    )
    module.check_add = lambda nodes, new: (
        ["vai trò bị chặn"] if new["hostname"] == "blocked" else []
    )
    module.check_remove = lambda nodes, node: (
        ["còn giữ dữ liệu"] if node["hostname"] == "pinned" else []
    )
    module.deploy_order = lambda roles: sorted(roles)
    module.remove_order = lambda roles: sorted(roles, reverse=True)
    return module


class FakeSSH:
    """Ghi lại lệnh SSH theo máy; `fail` = chuỗi con của lệnh cần trả exit 1."""

    def __init__(self):
        self.calls = []
        self.fail = set()
        self.gate = None
        self.status_lines = []

    @contextmanager
    def open_shell(self, address, creds, deadline=1800):
        assert creds.fingerprint == FINGERPRINT
        yield address

    def run_command(self, address, command, on_line, stdin=None, timeout=1200):
        if self.gate is not None:
            self.gate.wait(5)
        self.calls.append((address, command, stdin))
        on_line("chạy: " + command[:60])
        if "deploy.sh status" in command:
            for line in self.status_lines:
                on_line(line)
        return 1 if any(part in command for part in self.fail) else 0

    def commands(self, address):
        return [command for host, command, _ in self.calls if host == address]


@pytest.fixture
def env(tmp_path, monkeypatch):
    path = tmp_path / "registry.sqlite3"
    monkeypatch.setenv("CLUSTER_REGISTRY_PATH", str(path))
    monkeypatch.delenv("CLUSTER_SSH_KEY", raising=False)
    dotenv = tmp_path / "dotenv"
    dotenv.write_text("ES_PASSWORD=dotenv-secret\n")
    monkeypatch.setenv("CLUSTER_DOTENV", str(dotenv))
    monkeypatch.setitem(sys.modules, "serving.cluster_plan", fake_plan())
    ssh = FakeSSH()
    monkeypatch.setattr(cluster_ssh, "open_shell", ssh.open_shell)
    monkeypatch.setattr(cluster_ssh, "run_command", ssh.run_command)
    monkeypatch.setattr("serving.cluster.open_shell", ssh.open_shell)
    monkeypatch.setattr("serving.cluster.run_command", ssh.run_command)
    monkeypatch.setattr(
        "serving.cluster.read_fingerprint",
        lambda address, port: {"algorithm": "ssh-ed25519", "fingerprint": FINGERPRINT},
    )

    def read_resources(address, creds):
        assert creds.fingerprint == FINGERPRINT
        assert creds.key_path or creds.password.get_secret_value() == SECRET
        return SAMPLE

    monkeypatch.setattr("serving.cluster.read_resources", read_resources)
    return types.SimpleNamespace(path=path, ssh=ssh, tmp=tmp_path)


def wait_op(client, op_id, timeout=5):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        op = client.get(f"/api/operations/{op_id}").json()
        if op["state"] in ("succeeded", "failed"):
            return op
        time.sleep(0.02)
    raise AssertionError("operation chưa xong")


def probe(client, address=WORKER["address"], password=SECRET):
    login = {
        "address": address,
        "port": 22,
        "username": "demo",
        "password": password,
        "fingerprint": FINGERPRINT,
    }
    response = client.post("/api/ssh/resources", json=login)
    assert response.status_code == 200, response.text
    return response.json()["probe_id"]


def add(client, form=WORKER, password=SECRET):
    payload = {**form, "probe_id": probe(client, form["address"]), "budget": BUDGET}
    response = client.post("/api/nodes", json={**payload, "password": password})
    assert response.status_code == 202, response.text
    body = response.json()
    return body["node"], wait_op(client, body["operation"])


def node_state(client, node_id):
    return next(n for n in client.get("/api/nodes").json() if n["id"] == node_id)


def test_master_is_listed_and_requests_are_guarded(env, monkeypatch):
    monkeypatch.setenv("CLUSTER_MASTER_HOSTNAME", "Lab-Master")
    monkeypatch.setenv("CLUSTER_MASTER_ADDRESS", "fd7a:115c:a1e0:0::0001")
    with TestClient(app, base_url="http://localhost") as client:
        assert client.get("/").status_code == 200
        assert client.get("/assets/cluster.js").status_code == 200
        assert client.get("/api/roles").json()["spark"] == "Spark worker"
        assert client.get("/api/config").json()["ssh_key"] is False
        (master,) = client.get("/api/nodes").json()
        assert (master["id"], master["hostname"], master["address"]) == (
            "master",
            "lab-master",
            "fd7a:115c:a1e0::1",
        )
        assert client.get("/api/nodes", headers={"Host": "example.test"}).status_code == 400
        headers = {"Origin": "http://example.test"}
        assert client.post("/api/nodes/plan", json=WORKER, headers=headers).status_code == 403
        master_form = {**WORKER, "hostname": "Lab-Master"}
        assert client.post("/api/nodes/plan", json=master_form).status_code == 409
        assert client.post("/api/nodes/master/redeploy", json={}).status_code == 422
        for invalid in (
            {"hostname": "bad name"},
            {"address": "192.168.0.10:8080"},
            {"address": "::ffff:127.0.0.1"},
            {"address": "fe80::1"},
            {"roles": []},
            {"roles": ["unknown"]},
        ):
            assert client.post("/api/nodes/plan", json={**WORKER, **invalid}).status_code == 422


def test_add_host_syncs_code_writes_env_and_deploys(env):
    with TestClient(app, base_url="http://localhost") as client:
        assert client.post("/api/nodes/plan", json=WORKER).json() == {"blocking": []}
        node, op = add(client)
        assert op["state"] == "succeeded", op
        assert op["kind"] == "add"
        assert node["hostname"] == "spark-01"
        commands = env.ssh.commands(WORKER["address"])
        assert commands[0].startswith("mkdir -p nyc-taxi-analytics && tar -xzf -")
        assert commands[1] == "umask 077 && cat > nyc-taxi-analytics/.env"
        assert env.ssh.calls[1][2] == b"ES_PASSWORD=dotenv-secret\n"
        assert "cat > nyc-taxi-analytics/.env.cluster" in commands[2]
        assert commands[3] == "cd nyc-taxi-analytics && bash scripts/deploy.sh up kafka spark"
        archive = env.ssh.calls[0][2]
        assert b"scripts/healthcheck.py" in gzip.decompress(archive)
        assert env.ssh.calls[2][2] == b"SELF=spark-01\nPEERS=spark-01\n"
        saved = node_state(client, node["id"])
        assert saved["state"] == "active"
        with connect(env.path) as db:
            assert db.execute("SELECT deployed FROM nodes").fetchone()[0] == 1
        assert saved["resource_profile"]["budget"] == BUDGET
        log = client.get(f"/api/operations/{op['id']}?since=0").json()["log"]
        assert log[-1]["line"] == "Hoàn tất."
        tail = client.get(f"/api/operations/{op['id']}?since={log[-2]['seq']}").json()["log"]
        assert [entry["line"] for entry in tail] == ["Hoàn tất."]
        assert client.get("/api/operations").json()[0]["id"] == op["id"]
    # mật khẩu không bao giờ nằm trong SQLite
    stored = env.path.read_bytes().decode("latin-1")
    assert SECRET not in stored and "dotenv-secret" not in stored


def test_add_is_blocked_by_plan_and_identity(env):
    with TestClient(app, base_url="http://localhost") as client:
        blocked = {**WORKER, "hostname": "blocked"}
        assert client.post("/api/nodes/plan", json=blocked).json() == {
            "blocking": ["vai trò bị chặn"]
        }
        probe_id = probe(client)
        payload = {**blocked, "probe_id": probe_id, "budget": BUDGET, "password": SECRET}
        response = client.post("/api/nodes", json=payload)
        assert response.status_code == 409
        assert response.json()["detail"] == {"blocking": ["vai trò bị chặn"]}
        too_big = {**payload, "hostname": "ok", "budget": {**BUDGET, "disk_gib": 101}}
        assert client.post("/api/nodes", json=too_big).status_code == 422
        # bị chặn thì kết quả probe vẫn còn dùng được
        node, op = add(client)
        assert op["state"] == "succeeded"
        assert client.post("/api/nodes/plan", json=WORKER).status_code == 200
        dup = {**WORKER, "hostname": "other", "probe_id": probe(client), "budget": BUDGET}
        assert client.post("/api/nodes", json={**dup, "password": SECRET}).status_code == 409
        missing_password = {**WORKER, "hostname": "x", "probe_id": probe_id, "budget": BUDGET}
        assert client.post("/api/nodes", json=missing_password).status_code == 422
        assert len(client.get("/api/nodes").json()) == 2


def test_failed_deploy_marks_node_failed_and_retry_succeeds(env):
    env.ssh.fail.add("deploy.sh up")
    with TestClient(app, base_url="http://localhost") as client:
        node, op = add(client)
        assert op["state"] == "failed"
        assert "deploy.sh up thất bại" in op["error"]
        assert node_state(client, node["id"])["state"] == "failed"
        route = f"/api/nodes/{node['id']}/redeploy"
        assert client.post(route, json={}).status_code == 202  # không có mật khẩu
        failed = wait_op(client, client.get("/api/operations").json()[0]["id"])
        assert "mật khẩu" in failed["error"]
        env.ssh.fail.clear()
        retry = client.post(route, json={"password": SECRET}).json()["operation"]
        assert wait_op(client, retry)["state"] == "succeeded"
        assert node_state(client, node["id"])["state"] == "active"


def test_decommission_requires_confirmation_and_deletes_only_after_success(env):
    with TestClient(app, base_url="http://localhost") as client:
        node, _ = add(client)
        route = f"/api/nodes/{node['id']}"
        assert client.get(route + "/plan-remove").json() == {"blocking": []}
        wrong = client.post(route + "/decommission", json={"confirm": "nope", "password": SECRET})
        assert wrong.status_code == 422

        env.ssh.fail.add("deploy.sh drain")
        ok = {"confirm": "spark-01", "password": SECRET}
        op = wait_op(client, client.post(route + "/decommission", json=ok).json()["operation"])
        assert op["state"] == "failed"
        assert node_state(client, node["id"])["state"] == "failed"
        assert not any("deploy.sh down" in c for c in env.ssh.commands(WORKER["address"]))

        env.ssh.fail.clear()
        op = wait_op(client, client.post(route + "/decommission", json=ok).json()["operation"])
        assert op["state"] == "succeeded", op
        commands = env.ssh.commands(WORKER["address"])
        assert commands[-2].endswith("deploy.sh drain spark kafka")
        assert commands[-1].endswith("deploy.sh down spark kafka")
        assert len(client.get("/api/nodes").json()) == 1


def test_decommission_shows_blocking_reasons(env):
    with TestClient(app, base_url="http://localhost") as client:
        node, _ = add(client, {**WORKER, "hostname": "pinned"})
        route = f"/api/nodes/{node['id']}"
        assert client.get(route + "/plan-remove").json() == {"blocking": ["còn giữ dữ liệu"]}
        response = client.post(route + "/decommission", json={"confirm": "pinned"})
        assert response.status_code == 409
        assert response.json()["detail"]["blocking"] == ["còn giữ dữ liệu"]
        # máy đang chạy không được bỏ khỏi danh bạ trực tiếp
        assert client.delete(route, params={"confirm": "pinned"}).status_code == 409


def test_peer_env_is_pushed_with_key_or_marked_stale(env, monkeypatch):
    with TestClient(app, base_url="http://localhost") as client:
        first, _ = add(client)
        second_form = {"hostname": "es-01", "address": "100.64.0.13", "roles": ["elasticsearch"]}
        add(client, second_form)
        # không có khoá SSH: máy cũ được đánh dấu cần triển khai lại
        assert node_state(client, first["id"])["state"] == "stale"

        key = env.tmp / "id_ed25519"
        key.write_text("fake")
        monkeypatch.setenv("CLUSTER_SSH_KEY", str(key))
        third = {"hostname": "kafka-02", "address": "100.64.0.14", "roles": ["kafka"]}
        _, op = add(client, third, password=None)
        assert op["state"] == "succeeded", op
        for peer, address in ((first, WORKER["address"]), (None, "100.64.0.13")):
            pushed = [s for a, c, s in env.ssh.calls if a == address and ".env.cluster" in c]
            assert b"kafka-02" in pushed[-1]
            assert env.ssh.commands(address)[-1].endswith(
                "deploy.sh up " + ("kafka spark" if peer else "elasticsearch")
            )
        assert node_state(client, first["id"])["state"] == "active"


def test_one_operation_per_node_and_restart_recovery(env):
    with TestClient(app, base_url="http://localhost") as client:
        node, _ = add(client)
        env.ssh.gate = threading.Event()
        route = f"/api/nodes/{node['id']}/redeploy"
        first = client.post(route, json={"password": SECRET})
        assert first.status_code == 202
        assert client.post(route, json={"password": SECRET}).status_code == 409
        env.ssh.gate.set()
        assert wait_op(client, first.json()["operation"])["state"] == "succeeded"
        env.ssh.gate = None

    # tiến trình cũ chết giữa chừng: thao tác dở dang bị đánh dấu lỗi khi khởi động lại
    with connect(env.path) as db:
        db.execute(
            "INSERT INTO operations (id, node_id, hostname, kind, state, created_at) "
            "VALUES ('x', ?, 'spark-01', 'redeploy', 'running', '2026-12-15')",
            (node["id"],),
        )
    with TestClient(app, base_url="http://localhost") as client:
        op = client.get("/api/operations/x").json()
        assert op["state"] == "failed"
        assert "khởi động lại" in op["error"]
        assert node_state(client, node["id"])["state"] == "failed"
        assert client.get("/api/operations/missing").status_code == 404


def test_plan_module_missing_returns_503(env, monkeypatch):
    monkeypatch.setitem(sys.modules, "serving.cluster_plan", None)
    with TestClient(app, base_url="http://localhost") as client:
        response = client.post("/api/nodes/plan", json=WORKER)
        assert response.status_code == 503
        assert "cluster_plan" in response.json()["detail"]


def test_check_uses_deploy_status_over_ssh_or_port_probe(env, monkeypatch):
    def connect_port(host_port, timeout):
        assert host_port[0] == WORKER["address"]
        if host_port[1] == 38081:
            raise TimeoutError
        return nullcontext()

    monkeypatch.setattr("serving.cluster.socket.create_connection", connect_port)
    with TestClient(app, base_url="http://localhost") as client:
        node, _ = add(client)
        route = f"/api/nodes/{node['id']}/check"
        checked = client.post(route).json()
        assert [(c["role"], c["status"], c["source"]) for c in checked["health"]["checks"]] == [
            ("kafka", "reachable", "port"),
            ("spark", "unreachable", "port"),
        ]
        assert checked["heartbeat_at"]

        key = env.tmp / "id_ed25519"
        key.write_text("fake")
        monkeypatch.setenv("CLUSTER_SSH_KEY", str(key))
        env.ssh.status_lines = [
            '{"role": "kafka", "state": "running", "detail": "broker 2"}',
            "rác không phải JSON",
            '{"role": "spark", "state": "exited", "detail": "exit 137"}',
        ]
        checked = client.post(route).json()
        assert [(c["role"], c["status"], c["source"]) for c in checked["health"]["checks"]] == [
            ("kafka", "running", "ssh"),
            ("spark", "exited", "ssh"),
        ]
        assert env.ssh.commands(WORKER["address"])[-1].endswith("deploy.sh status kafka spark")
        assert client.post(f"/api/nodes/{uuid4()}/check").status_code == 404


def test_legacy_registry_is_migrated_and_can_be_forgotten(env):
    node_id = str(uuid4())
    with connect(env.path) as db:
        db.execute(
            "CREATE TABLE nodes (id TEXT PRIMARY KEY, hostname TEXT NOT NULL UNIQUE, "
            "address TEXT NOT NULL UNIQUE, roles TEXT NOT NULL, registered_at TEXT NOT NULL, "
            "health TEXT)"
        )
        db.execute(
            "INSERT INTO nodes VALUES (?, ?, ?, ?, ?, NULL)",
            (node_id, "legacy", WORKER["address"], '["spark"]', "2026-12-07T02:00:00Z"),
        )
    with TestClient(app, base_url="http://localhost") as client:
        worker = client.get("/api/nodes").json()[1]
        assert (worker["id"], worker["state"], worker["resource_profile"]) == (
            node_id,
            "registered",
            None,
        )
        # không có hồ sơ SSH thì triển khai lỗi rõ ràng
        op = client.post(f"/api/nodes/{node_id}/redeploy", json={"password": SECRET}).json()
        assert "hồ sơ SSH" in wait_op(client, op["operation"])["error"]
        route = f"/api/nodes/{node_id}"
        assert client.delete(route, params={"confirm": "wrong"}).status_code == 422
        assert client.delete(route, params={"confirm": "legacy"}).status_code == 204
        assert len(client.get("/api/nodes").json()) == 1


def kafka_ids(path):
    with connect(path) as db:
        return dict(db.execute("SELECT hostname, kafka_node_id FROM nodes"))


def test_kafka_ids_are_stable_and_never_reused(env):
    with TestClient(app, base_url="http://localhost") as client:
        first, _ = add(client)
        es = {"hostname": "es-01", "address": "100.64.0.13", "roles": ["elasticsearch"]}
        add(client, es)
        second = {"hostname": "kafka-02", "address": "100.64.0.14", "roles": ["kafka"]}
        node, _ = add(client, second)
        assert kafka_ids(env.path) == {"spark-01": 1, "es-01": None, "kafka-02": 2}
        assert node_state(client, node["id"])["kafka_node_id"] == 2
        op = client.post(
            f"/api/nodes/{node['id']}/decommission",
            json={"password": SECRET, "confirm": "kafka-02"},
        ).json()
        assert wait_op(client, op["operation"])["state"] == "succeeded"
        third = {"hostname": "kafka-03", "address": "100.64.0.15", "roles": ["kafka"]}
        add(client, third)
        # id 2 đã dùng thì không cấp lại
        assert kafka_ids(env.path) == {"spark-01": 1, "es-01": None, "kafka-03": 3}


def test_legacy_kafka_ids_follow_old_hostname_order(env, monkeypatch):
    monkeypatch.setenv("CLUSTER_MASTER_ADDRESS", "100.64.0.1")
    monkeypatch.setenv("CLUSTER_MASTER_ROLES", "kafka,airflow")
    with connect(env.path) as db:
        db.execute(
            "CREATE TABLE nodes (id TEXT PRIMARY KEY, hostname TEXT NOT NULL UNIQUE, "
            "address TEXT NOT NULL UNIQUE, roles TEXT NOT NULL, registered_at TEXT NOT NULL, "
            "health TEXT)"
        )
        for i, host in enumerate(("zeta", "alpha")):
            db.execute(
                "INSERT INTO nodes VALUES (?, ?, ?, ?, ?, NULL)",
                (str(uuid4()), host, f"100.64.0.{20 + i}", '["kafka"]', f"2026-12-0{i + 1}"),
            )
    with TestClient(app, base_url="http://localhost"):
        pass
    # cách đánh số cũ: hostname sắp xếp alpha=1, vinlap(master)=2, zeta=3
    assert kafka_ids(env.path) == {"alpha": 1, "zeta": 3}
    with connect(env.path) as db:
        meta = dict(db.execute("SELECT key, value FROM cluster_meta"))
    assert meta == {"kafka_node_id:master": 2, "kafka_node_id_max": 3}


def test_kafka_grows_from_deployed_master_one_machine_at_a_time(env, monkeypatch):
    """Master đã dựng Kafka; thêm worker-1 rồi worker-2 qua console, không bị chặn."""
    monkeypatch.setitem(sys.modules, "serving.cluster_plan", real_plan)
    monkeypatch.setenv("CLUSTER_MASTER_ADDRESS", "100.64.0.1")
    monkeypatch.setenv("CLUSTER_MASTER_ROLES", "silo,kafka,airflow,kibana")
    master_env = env.tmp / "master.env.cluster"
    monkeypatch.setenv("CLUSTER_MASTER_ENV_PATH", str(master_env))
    key = env.tmp / "id_ed25519"
    key.write_text("fake")
    monkeypatch.setenv("CLUSTER_SSH_KEY", str(key))

    def pushed_env(address):
        text = [s for a, c, s in env.ssh.calls if a == address and ".env.cluster" in c][-1]
        return dict(
            line.split("=", 1) for line in text.decode().splitlines() if not line.startswith("#")
        )

    workers = [
        {"hostname": f"worker-{i}", "address": f"100.64.0.{i + 1}", "roles": ["kafka", "spark"]}
        for i in (1, 2)
    ]
    with TestClient(app, base_url="http://localhost") as client:
        for worker in workers:
            assert client.post("/api/nodes/plan", json=worker).json() == {"blocking": []}
        _, op = add(client, workers[0], password=None)
        assert op["state"] == "succeeded", op
        w1 = pushed_env("100.64.0.2")
        assert (w1["KAFKA_NODE_ID"], w1["KAFKA_FORMAT"]) == ("2", "observer")
        assert w1["KAFKA_REPLICATION"] == "2" and w1["KAFKA_MIN_ISR"] == "1"
        assert env.ssh.commands("100.64.0.2")[-1].endswith("deploy.sh up kafka spark")

        _, op = add(client, workers[1], password=None)
        assert op["state"] == "succeeded", op
        w2 = pushed_env("100.64.0.3")
        assert (w2["KAFKA_NODE_ID"], w2["KAFKA_FORMAT"]) == ("3", "observer")
        assert w2["KAFKA_REPLICATION"] == "3" and w2["KAFKA_MIN_ISR"] == "2"
        # worker-1 được render lại: id giữ nguyên, bootstrap đủ 3 controller
        w1 = pushed_env("100.64.0.2")
        assert w1["KAFKA_NODE_ID"] == "2" and w1["KAFKA_REPLICATION"] == "3"
        assert w1["KAFKA_CONTROLLERS"] == ("1@100.64.0.1:9093,2@100.64.0.2:9093,3@100.64.0.3:9093")
        master = dict(
            line.split("=", 1) for line in master_env.read_text().splitlines() if "=" in line
        )
        assert master["KAFKA_NODE_ID"] == "1"
        assert master["KAFKA_BROKERS"] == "3"
