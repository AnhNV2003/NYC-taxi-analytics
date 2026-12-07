from contextlib import nullcontext

from fastapi.testclient import TestClient

from serving.cluster import app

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
