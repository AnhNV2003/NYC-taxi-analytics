import time

from fastapi.testclient import TestClient

from serving import cluster_health as health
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


def test_overview_endpoint(tmp_path, monkeypatch):
    monkeypatch.setenv("CLUSTER_REGISTRY_PATH", str(tmp_path / "r.sqlite3"))
    monkeypatch.setattr(
        "serving.cluster.overview", lambda t: {"checked_at": "x", "cards": [{"id": "kafka"}]}
    )
    with TestClient(app, base_url="http://localhost") as client:
        assert client.get("/api/overview").json()["cards"] == [{"id": "kafka"}]
