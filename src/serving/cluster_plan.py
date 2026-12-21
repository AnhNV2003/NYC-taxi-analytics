"""M2: cụm tĩnh 3 máy khai báo sẵn trong `conf/cluster.yaml`, hàm thuần + CLI nhỏ.

Mọi máy kafka là broker + controller, quorum KRaft tĩnh (`controller.quorum.voters` = cả 3 máy),
node id cố định trong file cấu hình. Silo chạy trên host (endpoint ngoài), không phải vai trò máy.

    PYTHONPATH=src python -m serving.cluster_plan check conf/cluster.yaml
    PYTHONPATH=src python -m serving.cluster_plan render conf/cluster.yaml --out deploy/
    PYTHONPATH=src python -m serving.cluster_plan nodes conf/cluster.yaml   # cho scripts/cluster.sh
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import re
import sys
from ipaddress import ip_address
from pathlib import Path

import yaml

ROLE_ORDER = [
    "kafka",
    "elasticsearch",
    "logs",
    "kibana",
    "spark",
    "airflow",
    "simulator",
    "crawler",
    "stream",
    "alerts",
    "forecast",
    "serving",
]
# Vai trò chỉ được có đúng một máy
SINGLETON_ROLES = ("airflow", "kibana", "logs", "simulator", "serving")
KAFKA_VOTERS = 3
MIN_ES_NODES = 3
# heap trong file cấu hình -> biến môi trường compose
HEAP_KEYS = {
    "elasticsearch": "ES_HEAP",
    "kafka": "KAFKA_HEAP",
    "spark_worker": "SPARK_WORKER_MEMORY",
}
SIZE = re.compile(r"[1-9][0-9]*[mg]")
ENV_KEY = re.compile(r"[A-Z][A-Z0-9_]*")
HOSTNAME = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")

KAFKA_PORT, KAFKA_CONTROLLER_PORT = 9092, 9093
ES_PORT, ES_TRANSPORT_PORT = 9200, 9300
SPARK_MASTER_PORT, SPARK_MASTER_UI_PORT = 37077, 38080
# Cluster id Kafka cố định (22 ký tự base64url), mọi broker phải dùng chung
KAFKA_CLUSTER_ID = base64.urlsafe_b64encode(hashlib.md5(b"nyc-taxi-kafka").digest())[:22]


class PlanError(ValueError):
    """Cấu hình cụm sai; `reasons` là danh sách lỗi tiếng Việt."""

    def __init__(self, reasons: list[str]) -> None:
        super().__init__("\n".join(reasons))
        self.reasons = reasons


def load(path: str | Path) -> dict:
    """Đọc + kiểm tra file cấu hình; sai thì PlanError."""
    cfg = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
    reasons = validate(cfg)
    if reasons:
        raise PlanError(reasons)
    return cfg


def deploy_order(roles) -> list[str]:
    """Thứ tự bật theo phụ thuộc; vai trò lạ bị loại."""
    wanted = set(roles)
    return [role for role in ROLE_ORDER if role in wanted]


def holders(cfg: dict, role: str) -> list[dict]:
    return [n for n in cfg["nodes"] if role in n["roles"]]


def find_node(cfg: dict, hostname: str) -> dict:
    for node in cfg["nodes"]:
        if node["hostname"] == hostname:
            return node
    raise KeyError(f"không có máy {hostname} trong cấu hình")


def _check_node(node, index: int) -> list[str]:
    if not isinstance(node, dict):
        return [f"Máy thứ {index + 1} phải là một mapping."]
    name = node.get("hostname") or f"máy thứ {index + 1}"
    reasons = []
    if not isinstance(node.get("hostname"), str) or not HOSTNAME.fullmatch(node["hostname"]):
        reasons.append(f"{name}: hostname không hợp lệ.")
    try:
        ip_address(str(node.get("address")))
    except ValueError:
        reasons.append(f"{name}: address không phải địa chỉ IP.")
    roles = node.get("roles")
    if not isinstance(roles, list) or not roles:
        reasons.append(f"{name}: cần ít nhất một vai trò.")
    else:
        unknown = sorted(set(map(str, roles)) - set(ROLE_ORDER))
        if unknown:
            reasons.append(f"{name}: vai trò không hợp lệ: {', '.join(unknown)}.")
        if "kafka" in roles and not isinstance(node.get("kafka_node_id"), int):
            reasons.append(f"{name}: máy kafka cần kafka_node_id (số nguyên).")
    for key, value in (node.get("heap") or {}).items():
        if key not in HEAP_KEYS:
            reasons.append(f"{name}: heap không hỗ trợ khoá {key}.")
        elif not SIZE.fullmatch(str(value)):
            reasons.append(f"{name}: heap {key}={value} phải dạng 512m hoặc 1g.")
    for key in node.get("env") or {}:
        if not ENV_KEY.fullmatch(str(key)):
            reasons.append(f"{name}: tên biến env không hợp lệ: {key}.")
    return reasons


def validate(cfg) -> list[str]:
    """Lý do cấu hình không dùng được; rỗng = hợp lệ."""
    if not isinstance(cfg, dict) or not isinstance(cfg.get("nodes"), list) or not cfg["nodes"]:
        return ["Thiếu danh sách nodes."]
    cluster = cfg.get("cluster")
    if not isinstance(cluster, dict) or not str(cluster.get("silo_endpoint", "")).startswith(
        "http"
    ):
        return ["Thiếu cluster.silo_endpoint (ví dụ http://10.13.31.1:9000)."]
    reasons = [r for i, n in enumerate(cfg["nodes"]) for r in _check_node(n, i)]
    if reasons:
        return reasons
    nodes = cfg["nodes"]
    for key in ("hostname", "address"):
        seen = [n[key] for n in nodes]
        dup = sorted({v for v in seen if seen.count(v) > 1})
        if dup:
            reasons.append(f"Trùng {key}: {', '.join(dup)}.")
    for role in SINGLETON_ROLES:
        count = len(holders(cfg, role))
        if count != 1:
            reasons.append(f"Vai trò {role} phải có đúng 1 máy (đang có {count}).")
    kafka = holders(cfg, "kafka")
    if len(kafka) != KAFKA_VOTERS:
        reasons.append(f"Kafka cần đúng {KAFKA_VOTERS} máy (voter KRaft), đang có {len(kafka)}.")
    ids = [n["kafka_node_id"] for n in kafka]
    if len(set(ids)) != len(ids) or any(i < 1 for i in ids):
        reasons.append("kafka_node_id phải là số dương và không trùng nhau.")
    es = holders(cfg, "elasticsearch")
    if len(es) < MIN_ES_NODES:
        reasons.append(
            f"Elasticsearch cần ít nhất {MIN_ES_NODES} máy để chịu lỗi 1 máy, đang có {len(es)}."
        )
    rf = cluster.get("kafka", {}).get("replication", 3)
    isr = cluster.get("kafka", {}).get("min_isr", 2)
    if not 1 <= isr < rf <= len(kafka):
        reasons.append(
            f"Kafka cần 1 ≤ min_isr < replication ≤ số broker (đang {isr}, {rf}, {len(kafka)})."
        )
    replicas = cluster.get("elasticsearch", {}).get("replicas", 1)
    if not 0 <= replicas < len(es):
        reasons.append(f"ES replicas={replicas} phải nhỏ hơn số node ES ({len(es)}).")
    return reasons


def render_env(cfg: dict, node: dict) -> str:
    """Nội dung `.env.cluster` cho `node` (không chứa mật khẩu; mật khẩu nằm ở `.env`)."""
    cluster = cfg["cluster"]
    kafka_cfg = cluster.get("kafka", {})
    kafka = holders(cfg, "kafka")
    es = holders(cfg, "elasticsearch")
    first = {role: (holders(cfg, role) or [None])[0] for role in ROLE_ORDER}

    env = {
        "NODE_HOSTNAME": node["hostname"],
        "NODE_ADDRESS": node["address"],
        "NODE_ROLES": ",".join(deploy_order(node["roles"])),
        "BIND_HOST": node["address"],
        "MINIO_ENDPOINT": cluster["silo_endpoint"],
        "KAFKA_BOOTSTRAP": ",".join(f"{n['address']}:{KAFKA_PORT}" for n in kafka),
        "KAFKA_CONTROLLER_QUORUM_VOTERS": ",".join(
            f"{n['kafka_node_id']}@{n['address']}:{KAFKA_CONTROLLER_PORT}" for n in kafka
        ),
        "KAFKA_CLUSTER_ID": KAFKA_CLUSTER_ID.decode(),
        "KAFKA_BROKERS": str(len(kafka)),
        "KAFKA_REPLICATION": str(kafka_cfg.get("replication", 3)),
        "KAFKA_MIN_ISR": str(kafka_cfg.get("min_isr", 2)),
        "KAFKA_PARTITIONS": str(kafka_cfg.get("partitions", 3)),
        "ES_URL": f"http://{es[0]['address']}:{ES_PORT}",
        # client Python đọc ES_HOSTS (cả 3 node); ES_URL = node đầu cho gọi HTTP thô
        "ES_HOSTS": ",".join(f"http://{n['address']}:{ES_PORT}" for n in es),
        "ES_HOSTS_JSON": json.dumps([f"http://{n['address']}:{ES_PORT}" for n in es]).replace(
            " ", ""
        ),
        "ES_SEED_HOSTS": ",".join(f"{n['address']}:{ES_TRANSPORT_PORT}" for n in es),
        "ES_INITIAL_MASTERS": ",".join(n["hostname"] for n in es),
        "ES_NODES": str(len(es)),
        "ES_REPLICAS": str(cluster.get("elasticsearch", {}).get("replicas", 1)),
        "ES_NODE_NAME": node["hostname"],
        # Fluent Bit ghi vào node ES đầu
        "LOG_ES_HOST": es[0]["address"],
    }
    if "kafka" in node["roles"]:
        env["KAFKA_NODE_ID"] = str(node["kafka_node_id"])
    for role, key, fmt in (
        ("kibana", "KIBANA_URL", "http://{}:5601"),
        ("logs", "LOG_ADDRESS", "{}:24224"),
        ("simulator", "SIM_URL", "http://{}:8000"),
        ("serving", "QUERY_API_URL", "http://{}:8001"),
        ("airflow", "SPARK_MASTER_URL", f"spark://{{}}:{SPARK_MASTER_PORT}"),
        ("airflow", "SPARK_MASTER_UI", f"http://{{}}:{SPARK_MASTER_UI_PORT}"),
    ):
        if first[role]:
            env[key] = fmt.format(first[role]["address"])
    heap = node.get("heap") or {}
    for key, name in HEAP_KEYS.items():
        if key in heap:
            env[name] = str(heap[key])
    if "spark_worker" in heap:
        # trần container = bộ nhớ executor + 1g cho JVM worker và Python
        size = str(heap["spark_worker"])
        mib = int(size[:-1]) * (1024 if size.endswith("g") else 1)
        env["SPARK_WORKER_CONTAINER_MEMORY"] = f"{mib + 1024}m"
    env.update({str(k): str(v) for k, v in (node.get("env") or {}).items()})
    lines = [f"# Sinh tự động từ conf/cluster.yaml cho {node['hostname']}, không sửa tay"]
    # giá trị có ngoặc kép (JSON) phải bọc nháy đơn, compose mới giữ nguyên
    lines += [
        f"{key}='{value}'" if '"' in value else f"{key}={value}" for key, value in env.items()
    ]
    return "\n".join(lines) + "\n"


def render_all(cfg: dict) -> dict[str, str]:
    """{hostname: nội dung .env.cluster} cho mọi máy."""
    return {node["hostname"]: render_env(cfg, node) for node in cfg["nodes"]}


def targets(cfg: dict) -> dict[str, str]:
    """Địa chỉ dịch vụ cho trang tổng quan (tham số của cluster_health.Targets)."""
    env = dict(
        line.split("=", 1)
        for line in render_env(cfg, cfg["nodes"][0]).splitlines()
        if not line.startswith("#")
    )
    airflow = holders(cfg, "airflow")[0]["address"]
    return {
        "es_url": env["ES_URL"],
        "kibana_url": env["KIBANA_URL"],
        "kafka_bootstrap": env["KAFKA_BOOTSTRAP"],
        "silo_url": env["MINIO_ENDPOINT"],
        "spark_url": env["SPARK_MASTER_UI"],
        "airflow_url": f"http://{airflow}:8080",
        "sim_url": env["SIM_URL"],
        "api_url": env["QUERY_API_URL"],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Cụm tĩnh từ conf/cluster.yaml")
    parser.add_argument("command", choices=("check", "render", "nodes"))
    parser.add_argument("config", type=Path)
    parser.add_argument("--out", type=Path, default=Path("deploy"))
    args = parser.parse_args(argv)
    try:
        cfg = load(args.config)
    except PlanError as exc:
        for reason in exc.reasons:
            print(f"LỖI: {reason}", file=sys.stderr)
        return 1
    if args.command == "render":
        for hostname, text in render_all(cfg).items():
            target = args.out / hostname / ".env.cluster"
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text, encoding="utf-8")
            print(target)
    elif args.command == "nodes":
        # mỗi dòng: hostname address vai-trò,... (thứ tự deploy)
        for node in cfg["nodes"]:
            print(node["hostname"], node["address"], ",".join(deploy_order(node["roles"])))
    else:
        print(f"OK: {len(cfg['nodes'])} máy")
    return 0


if __name__ == "__main__":
    sys.exit(main())
