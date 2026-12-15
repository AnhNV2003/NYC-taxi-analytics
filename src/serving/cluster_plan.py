"""M2: kế hoạch triển khai nhiều máy, hàm thuần (không I/O) cho web quản lý cụm.

Mỗi node là dict: `id`, `hostname`, `address`, `roles` (tên Role trong serving.cluster),
tuỳ chọn `deployed: bool` (đã chạy `deploy.sh up` ít nhất một lần).

Chính sách Kafka (KRaft, quorum động KIP-853): mọi máy kafka là broker + controller.
- Node id ổn định: registry cấp `kafka_node_id` (max từng dùng + 1, không tái dùng) khi đăng ký.
- Máy kafka đầu tiên format `--standalone`; máy sau format `--no-initial-controllers`, vào làm
  observer rồi `deploy.sh up kafka` tự add-controller tới khi đủ min(3, số broker) voter, sau đó
  nâng replication và chia lại partition.
- Gỡ máy: `deploy.sh drain kafka` chuyển partition đi, remove-controller (bù observer nếu thiếu
  voter), rồi mới `down`. Nên thêm/bớt máy kafka lúc nào cũng được, trừ gỡ máy kafka cuối cùng.
"""

from __future__ import annotations

import base64
import hashlib

ROLE_ORDER = [
    "silo",
    "kafka",
    "elasticsearch",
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
# Vai trò chỉ được có đúng một máy (Silo chạy 1 node, xem README)
SINGLETON_ROLES = ("airflow", "kibana", "simulator", "serving", "silo")

KAFKA_PORT, KAFKA_CONTROLLER_PORT = 9092, 9093
ES_PORT, ES_TRANSPORT_PORT = 9200, 9300
SPARK_MASTER_PORT, SPARK_MASTER_UI_PORT = 37077, 38080
DEFAULT_RF, DEFAULT_MIN_ISR = 3, 2
# Cluster id Kafka cố định (22 ký tự base64url), mọi broker phải dùng chung
KAFKA_CLUSTER_ID = base64.urlsafe_b64encode(hashlib.md5(b"nyc-taxi-kafka").digest())[:22]


def deploy_order(roles) -> list[str]:
    """Thứ tự bật theo phụ thuộc; vai trò lạ bị loại."""
    wanted = set(roles)
    return [role for role in ROLE_ORDER if role in wanted]


def remove_order(roles) -> list[str]:
    """Thứ tự tắt: ngược deploy_order."""
    return deploy_order(roles)[::-1]


def _holders(nodes, role: str) -> list[dict]:
    return sorted((n for n in nodes if role in n["roles"]), key=lambda n: n["hostname"])


def _host(address: str) -> str:
    # IPv6 cần ngoặc vuông trong URL/host:port
    return f"[{address}]" if ":" in address else address


def kafka_settings(n_brokers: int, rf: int = DEFAULT_RF, min_isr: int = DEFAULT_MIN_ISR):
    """(replication, min ISR) thực tế: không vượt số broker, chừa 1 replica được phép chết."""
    replication = max(1, min(rf, n_brokers))
    isr = 1 if replication == 1 else max(1, min(min_isr, replication - 1))
    return replication, isr


def render_env(
    nodes: list[dict], node: dict, rf: int = DEFAULT_RF, min_isr: int = DEFAULT_MIN_ISR
) -> str:
    """Nội dung `.env.cluster` cho `node` (không chứa mật khẩu; mật khẩu nằm ở `.env`)."""
    kafka = _holders(nodes, "kafka")
    es = _holders(nodes, "elasticsearch")
    replication, isr = kafka_settings(len(kafka), rf, min_isr)
    first = {role: (_holders(nodes, role) or [None])[0] for role in ROLE_ORDER}

    env = {
        "NODE_HOSTNAME": node["hostname"],
        "NODE_ADDRESS": node["address"],
        "NODE_ROLES": ",".join(deploy_order(node["roles"])),
        "BIND_HOST": node["address"],
    }
    if kafka:
        env["KAFKA_BOOTSTRAP"] = ",".join(f"{_host(n['address'])}:{KAFKA_PORT}" for n in kafka)
        missing = [n["hostname"] for n in kafka if not n.get("kafka_node_id")]
        if missing:
            raise ValueError(f"máy kafka chưa có kafka_node_id: {', '.join(missing)}")
        env["KAFKA_CONTROLLER_BOOTSTRAP"] = ",".join(
            f"{_host(n['address'])}:{KAFKA_CONTROLLER_PORT}" for n in kafka
        )
        # id@host:port: script drain dùng để nâng observer lên voter
        env["KAFKA_CONTROLLERS"] = ",".join(
            f"{n['kafka_node_id']}@{_host(n['address'])}:{KAFKA_CONTROLLER_PORT}" for n in kafka
        )
        env["KAFKA_CLUSTER_ID"] = KAFKA_CLUSTER_ID.decode()
        env["KAFKA_BROKERS"] = str(len(kafka))
        env["KAFKA_REPLICATION"] = str(replication)
        env["KAFKA_MIN_ISR"] = str(isr)
        env["KAFKA_RF_TARGET"] = str(rf)
        env["KAFKA_MIN_ISR_TARGET"] = str(min_isr)
        if "kafka" in node["roles"]:
            env["KAFKA_NODE_ID"] = str(node["kafka_node_id"])
            # standalone chỉ khi chưa máy kafka nào khác đã dựng (không thì vào làm observer)
            alive = [n for n in kafka if n["hostname"] != node["hostname"] and n.get("deployed")]
            env["KAFKA_FORMAT"] = "observer" if alive else "standalone"
    if es:
        env["ES_URL"] = f"http://{_host(es[0]['address'])}:{ES_PORT}"
        env["ES_HOSTS"] = ",".join(f"http://{_host(n['address'])}:{ES_PORT}" for n in es)
        env["ES_SEED_HOSTS"] = ",".join(f"{_host(n['address'])}:{ES_TRANSPORT_PORT}" for n in es)
        env["ES_INITIAL_MASTERS"] = ",".join(n["hostname"] for n in es)
        env["ES_NODES"] = str(len(es))
        env["ES_REPLICAS"] = str(min(1, len(es) - 1))
        env["ES_NODE_NAME"] = node["hostname"]
    for role, key, fmt in (
        ("silo", "MINIO_ENDPOINT", "http://{}:9000"),
        ("kibana", "KIBANA_URL", "http://{}:5601"),
        ("simulator", "SIM_URL", "http://{}:8000"),
        ("serving", "QUERY_API_URL", "http://{}:8001"),
        ("airflow", "SPARK_MASTER_URL", f"spark://{{}}:{SPARK_MASTER_PORT}"),
        ("airflow", "SPARK_MASTER_UI", f"http://{{}}:{SPARK_MASTER_UI_PORT}"),
    ):
        if first[role]:
            env[key] = fmt.format(_host(first[role]["address"]))
    lines = ["# Sinh tự động bởi serving.cluster_plan.render_env, không sửa tay"]
    lines += [f"{key}={value}" for key, value in env.items()]
    return "\n".join(lines) + "\n"


def check_add(nodes: list[dict], new_node: dict) -> list[str]:
    """Lý do chặn khi thêm `new_node` (hoặc cập nhật node cùng hostname); rỗng = được."""
    others = [n for n in nodes if n["hostname"] != new_node["hostname"]]
    reasons = []
    unknown = sorted(set(new_node["roles"]) - set(ROLE_ORDER))
    if unknown:
        reasons.append(f"Vai trò không hợp lệ: {', '.join(unknown)}.")
    for role in SINGLETON_ROLES:
        holder = _holders(others, role)
        if role in new_node["roles"] and holder:
            reasons.append(f"Vai trò {role} chỉ có một máy, đang ở {holder[0]['hostname']}.")
    if "spark" in new_node["roles"] and not _holders(others + [new_node], "airflow"):
        reasons.append("Spark worker cần máy airflow (chạy Spark master) đăng ký trước.")
    return reasons


def check_remove(nodes: list[dict], node: dict, es_replicas: int | None = None) -> list[str]:
    """Lý do chặn khi gỡ `node` khỏi cụm; rỗng = được (vẫn phải `deploy.sh drain` trước)."""
    rest = [n for n in nodes if n["hostname"] != node["hostname"]]
    reasons = []
    for role in SINGLETON_ROLES:
        if role in node["roles"] and not _holders(rest, role):
            reasons.append(f"{node['hostname']} là máy duy nhất có vai trò {role}.")
    if "kafka" in node["roles"] and not _holders(rest, "kafka"):
        # drain tự hạ replication khi còn >= 1 broker; máy cuối thì mất toàn bộ topic
        reasons.append(f"{node['hostname']} là broker Kafka cuối cùng; gỡ sẽ mất toàn bộ topic.")
    if "elasticsearch" in node["roles"]:
        before = len(_holders(nodes, "elasticsearch"))
        left = before - 1
        replicas = min(1, before - 1) if es_replicas is None else es_replicas
        if left < 1:
            reasons.append("Không còn node Elasticsearch nào.")
        elif left < replicas + 1:
            reasons.append(
                f"Còn {left} node Elasticsearch, không đủ cho {replicas} replica (cụm sẽ yellow)."
            )
    return reasons
