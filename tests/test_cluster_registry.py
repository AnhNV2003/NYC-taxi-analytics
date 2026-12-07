from contextlib import nullcontext
from sqlite3 import connect
from uuid import uuid4

from fastapi.testclient import TestClient

from serving.cluster import app
from serving.cluster_ssh import parse_resources

WORKER = {"hostname": "Spark-01", "address": "100.64.0.12", "roles": ["spark", "kafka"]}


def test_registry_persists_and_allows_update_and_delete(tmp_path, monkeypatch):
    monkeypatch.setenv("CLUSTER_REGISTRY_PATH", str(tmp_path / "registry.sqlite3"))
    with TestClient(app, base_url="http://localhost") as client:
        assert client.get("/").status_code == 200
        assert client.get("/assets/cluster.js").status_code == 200
        assert client.get("/api/roles").json()["spark"] == "Spark worker"
        (master,) = client.get("/api/nodes").json()
        assert master["kind"] == "master"
        assert master["hostname"] == "vinlap"
        response = client.post("/api/nodes", json=WORKER)
        assert response.status_code == 201
        node = response.json()
        assert node["hostname"] == "spark-01"
        assert node["roles"] == ["kafka", "spark"]
        route = "/api/nodes/" + node["id"]

    with TestClient(app, base_url="http://localhost") as client:
        assert client.get("/api/nodes").json() == [master, node]
        updated = client.put(route, json={**WORKER, "roles": ["spark", "spark"]}).json()
        assert updated["roles"] == ["spark"]
        assert updated["registered_at"] == node["registered_at"]
        assert client.delete(route).status_code == 204
        assert client.get("/api/nodes").json() == [master]
        assert client.delete(route).status_code == 404
        assert client.put(route, json=WORKER).status_code == 404


def test_registry_rejects_conflicting_and_invalid_entries(tmp_path, monkeypatch):
    monkeypatch.setenv("CLUSTER_REGISTRY_PATH", str(tmp_path / "registry.sqlite3"))
    with TestClient(app, base_url="http://127.0.0.1") as client:
        assert client.get("/api/nodes", headers={"Host": "example.test"}).status_code == 400
        assert client.post("/api/nodes", json=WORKER).status_code == 201
        assert client.post("/api/nodes", json={**WORKER, "address": "10.0.0.2"}).status_code == 409
        assert client.post("/api/nodes", json={**WORKER, "hostname": "another"}).status_code == 409
        for invalid in (
            {"hostname": "bad name"},
            {"address": "192.168.0.10:8080"},
            {"address": "::ffff:127.0.0.1"},
            {"address": "fe80::1"},
            {"roles": []},
            {"roles": ["unknown"]},
        ):
            assert client.post("/api/nodes", json={**WORKER, **invalid}).status_code == 422
        response = client.post(
            "/api/nodes",
            json={**WORKER, "hostname": "other", "address": "fd7a:115c:a1e0:0::0001"},
        )
        assert response.status_code == 201
        peer = response.json()
        assert peer["address"] == "fd7a:115c:a1e0::1"
        route = "/api/nodes/" + peer["id"]
        assert client.put(route, json=WORKER).status_code == 409
        assert any(node == peer for node in client.get("/api/nodes").json())


def test_health_probes_assigned_ports_and_invalidates_after_an_edit(tmp_path, monkeypatch):
    monkeypatch.setenv("CLUSTER_REGISTRY_PATH", str(tmp_path / "registry.sqlite3"))

    def connect(host_port, timeout):
        assert host_port[0] == WORKER["address"]
        assert timeout == 2
        if host_port[1] == 8081:
            raise TimeoutError
        assert host_port[1] == 9092
        return nullcontext()

    monkeypatch.setattr("serving.cluster.socket.create_connection", connect)
    with TestClient(app, base_url="http://localhost") as client:
        node = client.post("/api/nodes", json={**WORKER, "roles": [*WORKER["roles"], "crawler"]})
        route = "/api/nodes/" + node.json()["id"]
        assert (
            client.post(route + "/check", headers={"Origin": "http://example.test"}).status_code
            == 403
        )

        checked = client.post(route + "/check")
        assert checked.status_code == 200
        health = checked.json()["health"]
        assert health["checked_at"]
        assert health["checks"] == [
            {"role": "kafka", "port": 9092, "status": "reachable"},
            {"role": "spark", "port": 8081, "status": "unreachable"},
            {"role": "crawler", "port": None, "status": "unsupported"},
        ]
        assert client.get("/api/nodes").json()[1]["health"] == health
        assert client.put(route, json=WORKER).json()["health"] is None
        assert client.delete(route).status_code == 204
        assert client.post(route + "/check").status_code == 404


def test_master_is_always_listed_and_cannot_be_registered_or_removed(tmp_path, monkeypatch):
    monkeypatch.setenv("CLUSTER_REGISTRY_PATH", str(tmp_path / "registry.sqlite3"))
    monkeypatch.setenv("CLUSTER_MASTER_HOSTNAME", "Lab-Master")
    monkeypatch.setenv("CLUSTER_MASTER_ADDRESS", "fd7a:115c:a1e0:0::0001")
    with TestClient(app, base_url="http://localhost") as client:
        (master,) = client.get("/api/nodes").json()
        assert master["id"] == "master"
        assert master["hostname"] == "lab-master"
        assert master["address"] == "fd7a:115c:a1e0::1"
        assert "kafka" in master["roles"]

        assert (
            client.post("/api/nodes", json={**WORKER, "hostname": "Lab-Master"}).status_code == 409
        )
        payload = {**WORKER, "address": "fd7a:115c:a1e0::1"}
        assert client.post("/api/nodes", json=payload).status_code == 409
        assert client.delete("/api/nodes/master").status_code == 422

        response = client.post("/api/nodes", json={**WORKER, "roles": ["kibana", "stream", "silo"]})
        assert response.status_code == 201
        worker = response.json()
        assert worker["kind"] == "worker"
        assert set(worker["roles"]) == {"kibana", "stream", "silo"}
        route = "/api/nodes/" + worker["id"]
        assert client.put(route, json=payload).status_code == 409
        assert client.put(route, json={**WORKER, "roles": ["cluster-ui"]}).status_code == 422
        assert client.get("/api/nodes").json() == [master, worker]


def test_ssh_probe_validates_budget_and_saves_without_password(tmp_path, monkeypatch):
    database_path = tmp_path / "registry.sqlite3"
    monkeypatch.setenv("CLUSTER_REGISTRY_PATH", str(database_path))
    fingerprint = "SHA256:" + "A" * 43
    monkeypatch.setattr(
        "serving.cluster.read_fingerprint",
        lambda address, port: {"algorithm": "ssh-ed25519", "fingerprint": fingerprint},
    )
    sample = parse_resources(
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
    secret = "fixture-only-password"

    def read_resources(address, port, username, password, host_key):
        assert (address, port, username, host_key) == (WORKER["address"], 2222, "demo", fingerprint)
        assert password.get_secret_value() == secret
        return sample

    monkeypatch.setattr("serving.cluster.read_resources", read_resources)
    with TestClient(app, base_url="http://localhost") as client:
        target = {"address": WORKER["address"], "port": 2222}
        assert client.post("/api/ssh/fingerprint", json=target).json()["fingerprint"] == fingerprint
        login = {**target, "username": "demo", "password": secret, "fingerprint": fingerprint}
        invalid = client.post("/api/ssh/resources", json={**login, "fingerprint": ""})
        assert invalid.status_code == 422
        assert secret not in invalid.text
        response = client.post("/api/ssh/resources", json=login)
        assert response.status_code == 200
        assert secret not in response.text
        probe = response.json()
        assert probe["ssh"]["resources"]["cpu_used_pct"] == 20.0
        assert [disk["mount"] for disk in probe["ssh"]["resources"]["disks"]] == ["/", "/data pool"]
        budget = {"cpu_cores": 2, "memory_mib": 2048, "disk_gib": 12, "disk_mount": "/data pool"}
        payload = {**WORKER, "probe_id": probe["probe_id"], "budget": budget}
        assert (
            client.post(
                "/api/nodes", json={**payload, "budget": {**budget, "disk_gib": 101}}
            ).status_code
            == 422
        )
        assert (
            client.post("/api/nodes", json={**payload, "address": "100.64.0.99"}).status_code == 409
        )
        saved = client.post("/api/nodes", json=payload)
        assert saved.status_code == 201
        assert saved.json()["resource_profile"]["budget"] == budget
        assert client.post("/api/nodes", json=payload).status_code == 409
        assert client.get("/api/nodes").json()[1] == saved.json()
        assert secret not in database_path.read_bytes().decode("latin-1")


def test_preexisting_registry_is_migrated(tmp_path, monkeypatch):
    path = tmp_path / "registry.sqlite3"
    monkeypatch.setenv("CLUSTER_REGISTRY_PATH", str(path))
    node_id = str(uuid4())
    with connect(path) as db:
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
        assert worker["id"] == node_id
        assert worker["resource_profile"] is None
        assert client.put("/api/nodes/" + node_id, json=WORKER).status_code == 200
