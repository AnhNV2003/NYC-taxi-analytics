import sys
from pathlib import Path
from types import SimpleNamespace

from serving.cluster_plan import (
    check_add,
    check_remove,
    deploy_order,
    kafka_settings,
    remove_order,
    render_env,
)

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from healthcheck import cluster_checks, read_env_file, under_replicated  # noqa: E402


def node(hostname, address, *roles, **extra):
    return {"id": hostname, "hostname": hostname, "address": address, "roles": list(roles), **extra}


MASTER = node(
    "vinlap",
    "100.64.0.1",
    "silo",
    "kafka",
    "elasticsearch",
    "kibana",
    "airflow",
    "simulator",
    "serving",
)
B = node("b", "100.64.0.2", "kafka", "elasticsearch", "spark")
C = node("c", "100.64.0.3", "kafka", "spark", "crawler", "stream")
CLUSTER = [MASTER, B, C]


def parse(text):
    return dict(line.split("=", 1) for line in text.splitlines() if not line.startswith("#"))


def test_render_env_addresses_and_ids():
    env = parse(render_env(CLUSTER, C))
    assert env["NODE_ADDRESS"] == env["BIND_HOST"] == "100.64.0.3"
    assert env["NODE_ROLES"] == "kafka,spark,crawler,stream"
    # node id theo hostname đã sắp xếp: b=1, c=2, vinlap=3
    assert env["KAFKA_NODE_ID"] == "2"
    assert env["KAFKA_CONTROLLER_QUORUM"] == (
        "1@100.64.0.2:9093,2@100.64.0.3:9093,3@100.64.0.1:9093"
    )
    assert env["KAFKA_REPLICATION"] == "3" and env["KAFKA_MIN_ISR"] == "2"
    assert env["ES_SEED_HOSTS"] == "100.64.0.2:9300,100.64.0.1:9300"
    assert env["ES_INITIAL_MASTERS"] == "b,vinlap"
    assert env["ES_REPLICAS"] == "1"
    assert env["SPARK_MASTER_URL"] == "spark://100.64.0.1:37077"
    assert env["MINIO_ENDPOINT"] == "http://100.64.0.1:9000"


def test_render_env_deterministic_and_single_node():
    assert render_env(CLUSTER, B) == render_env(list(reversed(CLUSTER)), B)
    solo = node("solo", "192.168.1.5", "kafka", "elasticsearch", "silo", "airflow")
    env = parse(render_env([solo], solo))
    assert env["KAFKA_REPLICATION"] == "1" and env["KAFKA_MIN_ISR"] == "1"
    assert env["KAFKA_NODE_ID"] == "1" and env["ES_REPLICAS"] == "0"
    # máy không có kafka thì không có node id
    assert "KAFKA_NODE_ID" not in parse(render_env(CLUSTER, node("x", "10.0.0.9", "crawler")))


def test_render_env_ipv6_brackets():
    v6 = node("v6", "fd7a:115c::1", "kafka")
    assert "1@[fd7a:115c::1]:9093" in render_env([v6], v6)


def test_kafka_settings_caps_to_brokers():
    assert kafka_settings(1) == (1, 1)
    assert kafka_settings(2) == (2, 1)
    assert kafka_settings(5) == (3, 2)


def test_deploy_order():
    assert deploy_order(["serving", "kafka", "airflow", "silo", "spark", "x"]) == [
        "silo",
        "kafka",
        "spark",
        "airflow",
        "serving",
    ]
    assert remove_order(["kafka", "silo"]) == ["kafka", "silo"]


def test_check_add_singletons_and_master():
    assert check_add(CLUSTER, node("d", "100.64.0.4", "spark", "crawler")) == []
    reasons = check_add(CLUSTER, node("d", "100.64.0.4", "airflow", "kibana"))
    assert len(reasons) == 2 and "vinlap" in reasons[0]
    assert check_add([], node("d", "100.64.0.4", "spark"))  # chưa có master
    assert check_add(CLUSTER, node("d", "100.64.0.4", "bogus"))


def test_check_add_kafka_after_deploy_blocked():
    assert check_add(CLUSTER, node("d", "100.64.0.4", "kafka")) == []
    deployed = [dict(n, deployed=True) for n in CLUSTER]
    assert "KRaft" in check_add(deployed, node("d", "100.64.0.4", "kafka"))[0]
    # cập nhật máy kafka sẵn có không bị chặn
    assert check_add(deployed, dict(C, roles=["kafka", "spark"])) == []


def test_check_remove_rules():
    assert check_remove(CLUSTER, C, rf=2) == []
    assert "replication factor" in check_remove(CLUSTER, C)[0]
    master_reasons = check_remove(CLUSTER, MASTER, rf=1)
    assert any("airflow" in r for r in master_reasons)
    assert any("Elasticsearch" in r for r in master_reasons)  # 2 -> 1 node, replica 1
    assert check_remove(CLUSTER, B, rf=2, es_replicas=0) == []
    assert "KRaft" in check_remove(CLUSTER, dict(C, deployed=True), rf=2)[0]
    solo_es = node("e", "10.0.0.5", "elasticsearch")
    assert check_remove([solo_es], solo_es) == ["Không còn node Elasticsearch nào."]


def test_cluster_env_and_checks(tmp_path):
    path = tmp_path / ".env.cluster"
    path.write_text(render_env(CLUSTER, B))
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
