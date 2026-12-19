import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from serving import cluster_health as health
from serving import cluster_ssh
from serving.cluster import app
from serving.cluster_health import CheckError, Status, Targets, overview


def test_overview_groups_cards_pipeline_and_times_out_slow_checks():
    def slow(t):
        time.sleep(1)
        return Status("ok", "muộn")

    def broken(t):
        raise CheckError("cluster red")

    checks = [
        ("kafka", lambda t: Status("warn", "2 partition thiếu ISR")),
        ("elasticsearch", broken),
        ("spark", slow),
        ("simulator", lambda t: Status("ok", "giờ ảo")),
        ("stream", lambda t: Status("warn", "trễ")),
    ]
    started = time.monotonic()
    result = overview(Targets(), checks, deadline=0.3)
    assert time.monotonic() - started < 0.9
    cards = {card["id"]: card for card in result["cards"]}
    assert list(cards) == ["kafka", "elasticsearch", "spark", "pipeline"]
    assert cards["kafka"]["level"] == "warn"
    assert (cards["elasticsearch"]["level"], cards["elasticsearch"]["detail"]) == (
        "error",
        "CheckError: cluster red",
    )
    assert cards["spark"] == {
        "id": "spark",
        "name": "Spark",
        "level": "error",
        "detail": "quá thời gian chờ",
        "items": [],
    }
    pipeline = cards["pipeline"]
    assert pipeline["level"] == "warn"
    assert [item["name"] for item in pipeline["items"]] == ["Đồng hồ simulator", "Speed layer"]


def test_service_checks_map_levels(monkeypatch):
    responses = {
        "http://es/_cluster/health": {
            "status": "yellow",
            "number_of_nodes": 1,
            "active_shards": 3,
            "unassigned_shards": 1,
        },
        "http://spark/json/": {"status": "ALIVE", "aliveworkers": 0, "activeapps": []},
        "http://af/api/v2/monitor/health": {"scheduler": {"status": "healthy"}},
        "http://af/api/v2/dags?limit=100": {
            "dags": [{"dag_id": d, "is_paused": d == "maintenance"} for d in health.DAGS]
        },
    }

    def fake_http(url, timeout, body=None):
        if "/dagRuns" in url:
            state = "failed" if "ml_retrain" in url else "success"
            return {"dag_runs": [{"state": state}]}
        return responses[url]

    monkeypatch.setattr(health, "http_json", fake_http)
    t = Targets(es_url="http://es", spark_url="http://spark", airflow_url="http://af")
    assert health.check_elasticsearch(t).level == "warn"
    assert health.check_spark(t).detail == "master ALIVE, 0 worker sống, 0 app đang chạy"
    assert health.check_spark(t).level == "warn"
    airflow = health.check_airflow(t)
    assert airflow.level == "warn"
    assert {i["name"]: i["detail"] for i in airflow.items}["maintenance"] == "success, tạm dừng"
    assert "ml_retrain" in airflow.detail


CONFIG = str(Path(__file__).resolve().parents[1] / "conf/cluster.yaml")


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setenv("CLUSTER_CONFIG", CONFIG)
    calls = []

    def fake_run(address, command, on_line, timeout=900):
        calls.append((address, command))
        if " status " in command:
            on_line('{"role":"kafka","state":"running","detail":"kafka=healthy"}')
            on_line("rác")
            return 0
        on_line("ok")
        return 1 if "node3" in address or address.endswith(".13") else 0

    monkeypatch.setattr(cluster_ssh, "run", fake_run)
    with TestClient(app, base_url="http://localhost") as test_client:
        test_client.calls = calls
        yield test_client


def wait_done(client, op_id):
    for _ in range(100):
        op = client.get(f"/api/operations/{op_id}").json()
        if op["state"] != "running":
            return op
        time.sleep(0.02)
    raise AssertionError("thao tác chưa xong")


def test_overview_uses_cluster_addresses(client, monkeypatch):
    seen = {}
    monkeypatch.setattr(
        "serving.cluster.overview", lambda t: seen.setdefault("t", t) and {"cards": []}
    )
    client.get("/api/overview")
    t = seen["t"]
    assert t.silo_url == "http://10.13.31.1:9000"
    assert t.kafka_bootstrap.count(":9092") == 3
    assert t.spark_url == "http://10.13.31.11:38080"


def test_nodes_come_from_config(client):
    data = client.get("/api/nodes").json()
    assert [n["hostname"] for n in data["nodes"]] == ["node1", "node2", "node3"]
    assert data["nodes"][1]["roles"][:3] == ["kafka", "elasticsearch", "stream"]
    assert "silo" not in data["roles"]


def test_status_parses_deploy_output(client):
    data = client.post("/api/nodes/node2/status").json()
    assert data["error"] is None
    assert data["checks"] == [{"role": "kafka", "state": "running", "detail": "kafka=healthy"}]
    address, command = client.calls[-1]
    assert address == "10.13.31.12"
    assert command.startswith("cd nyc-taxi-analytics && bash scripts/deploy.sh status kafka")


def test_status_reports_ssh_error(client, monkeypatch):
    def boom(*args, **kwargs):
        raise cluster_ssh.SSHError("host key lạ")

    monkeypatch.setattr(cluster_ssh, "run", boom)
    assert client.post("/api/nodes/node1/status").json()["error"] == "host key lạ"


def test_stop_and_start_role(client):
    stop = client.post("/api/nodes/node2/roles/kafka/stop")
    assert stop.status_code == 202
    op = wait_done(client, stop.json()["operation"])
    assert op["state"] == "succeeded"
    assert client.calls[-1] == (
        "10.13.31.12",
        "cd nyc-taxi-analytics && bash scripts/deploy.sh down kafka",
    )
    start = client.post("/api/nodes/node2/roles/kafka/start").json()["operation"]
    wait_done(client, start)
    assert client.calls[-1][1].endswith("deploy.sh up kafka")
    ops = client.get("/api/operations").json()
    assert [(o["action"], o["state"]) for o in ops] == [
        ("start", "succeeded"),
        ("stop", "succeeded"),
    ]
    # lỗi exit code được ghi vào log
    failed = wait_done(
        client, client.post("/api/nodes/node3/roles/crawler/stop").json()["operation"]
    )
    assert failed["state"] == "failed" and "mã 1" in failed["log"][-1]["line"]


def test_role_action_guards(client):
    assert client.post("/api/nodes/node9/roles/kafka/stop").status_code == 404
    assert client.post("/api/nodes/node1/roles/spark/stop").status_code == 422
    assert client.post("/api/nodes/node1/roles/kafka/restart").status_code == 422
    cross = client.post(
        "/api/nodes/node1/roles/kafka/stop", headers={"Origin": "http://evil.example"}
    )
    assert cross.status_code == 403
    assert client.get("/", headers={"Host": "evil.example"}).status_code == 400
    page = client.get("/")
    assert "default-src 'self'" in page.headers["content-security-policy"]


def test_ssh_requires_pinned_known_hosts(tmp_path, monkeypatch):
    monkeypatch.setenv("CLUSTER_KNOWN_HOSTS", str(tmp_path / "none"))
    with pytest.raises(cluster_ssh.SSHError, match="pin"):
        cluster_ssh.run("10.13.31.11", "true", print)
