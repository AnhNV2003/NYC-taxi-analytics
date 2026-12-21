import copy
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from serving.cluster_plan import PlanError, deploy_order, load, main, render_all, validate

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from healthcheck import cluster_checks, read_env_file, under_replicated  # noqa: E402

CFG = yaml.safe_load((ROOT / "conf/cluster.yaml").read_text(encoding="utf-8"))


def parse(text):
    pairs = (line.split("=", 1) for line in text.splitlines() if not line.startswith("#"))
    return {k: v.strip("'") for k, v in pairs}


def test_repo_config_is_valid():
    assert validate(CFG) == []


def test_render_static_voters_silo_and_heap():
    env = {host: parse(text) for host, text in render_all(CFG).items()}
    voters = "1@10.13.31.11:9093,2@10.13.31.12:9093,3@10.13.31.13:9093"
    assert {e["KAFKA_CONTROLLER_QUORUM_VOTERS"] for e in env.values()} == {voters}
    assert [env[h]["KAFKA_NODE_ID"] for h in ("node1", "node2", "node3")] == ["1", "2", "3"]
    assert {e["MINIO_ENDPOINT"] for e in env.values()} == {"http://10.13.31.1:9000"}
    n2 = env["node2"]
    assert n2["NODE_ADDRESS"] == n2["BIND_HOST"] == "10.13.31.12"
    assert n2["KAFKA_REPLICATION"] == "3" and n2["KAFKA_MIN_ISR"] == "2"
    assert n2["ES_REPLICAS"] == "1" and n2["ES_INITIAL_MASTERS"] == "node1,node2,node3"
    assert n2["ES_HEAP"] == "900m" and n2["KAFKA_HEAP"] == "512m"
    n3 = env["node3"]
    assert n3["SPARK_WORKER_MEMORY"] == "1280m" and n3["SPARK_WORKER_CONTAINER_MEMORY"] == "2304m"
    assert "SPARK_WORKER_MEMORY" not in n2
    assert n2["STREAM_DRIVER_MEMORY"] == "768m"
    assert env["node3"]["ES_HEAP"] == "1g"
    assert "SPARK_WORKER_MEMORY" not in env["node1"]
    assert n2["SPARK_MASTER_URL"] == "spark://10.13.31.11:37077"
    assert n2["SIM_URL"] == "http://10.13.31.13:8000"
    # client ES biết cả 3 node, không phụ thuộc node1
    hosts = [f"http://10.13.31.1{i}:9200" for i in (1, 2, 3)]
    assert n2["ES_HOSTS"] == ",".join(hosts) and n2["ES_URL"] == hosts[0]
    assert json.loads(n2["ES_HOSTS_JSON"]) == hosts
    # không còn vai trò silo hay format động
    assert "silo" not in n2["NODE_ROLES"] and "KAFKA_FORMAT" not in n2


@pytest.mark.parametrize(
    ("mutate", "needle"),
    [
        (lambda c: c["nodes"][1]["roles"].append("kibana"), "kibana phải có đúng 1 máy"),
        (lambda c: c["nodes"][0]["roles"].remove("airflow"), "airflow phải có đúng 1 máy"),
        (lambda c: c["nodes"][1].update(kafka_node_id=1), "không trùng"),
        (lambda c: c["nodes"][2]["roles"].remove("kafka"), "đúng 3 máy"),
        (lambda c: c["nodes"][2]["roles"].remove("elasticsearch"), "ít nhất 3"),
        (lambda c: c["nodes"][0]["roles"].append("silo"), "vai trò không hợp lệ: silo"),
        (lambda c: c["nodes"][0]["heap"].update(kafka="lots"), "dạng 512m"),
        (lambda c: c["nodes"][1].update(address="10.13.31.11"), "Trùng address"),
        (lambda c: c["cluster"].pop("silo_endpoint"), "silo_endpoint"),
        (lambda c: c["cluster"]["kafka"].update(min_isr=3), "min_isr"),
    ],
)
def test_validate_rejects(mutate, needle):
    cfg = copy.deepcopy(CFG)
    mutate(cfg)
    assert any(needle in reason for reason in validate(cfg)), validate(cfg)


def test_load_and_cli(tmp_path, capsys):
    bad = tmp_path / "bad.yaml"
    bad.write_text("nodes: []\n")
    with pytest.raises(PlanError):
        load(bad)
    assert main(["check", str(bad)]) == 1
    assert main(["render", str(ROOT / "conf/cluster.yaml"), "--out", str(tmp_path)]) == 0
    assert (tmp_path / "node3/.env.cluster").read_text() == render_all(CFG)["node3"]
    capsys.readouterr()
    main(["nodes", str(ROOT / "conf/cluster.yaml")])
    assert capsys.readouterr().out.splitlines()[0] == (
        "node1 10.13.31.11 kafka,elasticsearch,logs,kibana,airflow"
    )


def test_deploy_order():
    assert deploy_order(["serving", "kafka", "airflow", "spark", "x"]) == [
        "kafka",
        "spark",
        "airflow",
        "serving",
    ]


def test_cluster_env_and_checks(tmp_path):
    path = tmp_path / ".env.cluster"
    path.write_text(render_all(CFG)["node2"])
    env = read_env_file(path)
    assert [name for name, _ in cluster_checks(env)] == [
        "kafka-cluster",
        "es-cluster",
        "spark-cluster",
        "silo-cluster",
    ]
    assert cluster_checks({}) == []


def test_under_replicated():
    part = SimpleNamespace
    topics = {
        "t": SimpleNamespace(
            partitions={
                0: part(replicas=[1, 2, 3], isrs=[1, 2, 3]),
                1: part(replicas=[1, 2, 3], isrs=[1]),
            }
        )
    }
    assert under_replicated(topics) == ["t/1"]


@pytest.mark.parametrize(
    ("env", "hosts"),
    [
        ({}, ["http://localhost:9200"]),
        ({"ES_URL": "http://a:9200/"}, ["http://a:9200"]),
        ({"ES_URL": "http://a:9200, http://b:9200"}, ["http://a:9200", "http://b:9200"]),
        (
            {"ES_URL": "http://a:9200", "ES_HOSTS": "http://a:9200,http://c:9200"},
            ["http://a:9200", "http://c:9200"],
        ),
    ],
)
def test_es_hosts_from_env(monkeypatch, env, hosts):
    import importlib

    import project_config

    for key in ("ES_URL", "ES_HOSTS"):
        monkeypatch.delenv(key, raising=False)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    cfg = importlib.reload(project_config)
    assert hosts == cfg.DEFAULT_ES_HOSTS and hosts[0] == cfg.DEFAULT_ES_URL
    monkeypatch.undo()
    importlib.reload(project_config)
