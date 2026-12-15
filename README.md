# NYC Taxi Analytics

Big Data final project: a Lambda architecture (batch layer + speed layer) on the NYC TLC yellow taxi
trip records, 2016-01 → latest published month (~689M trips, ~9.7 GB parquet).

- **Batch layer**: the historical 80% (2016-01 → 2023-08) is stored in an S3 data lake (Silo) and
  processed with Spark into cleaned (silver) and aggregated (gold) data.
- **Speed layer**: the newest 20% (2023-09 →) is served by simulated live sources (REST API, CSV file
  drop, SSE push, HTML portal) and crawled continuously into Kafka, then processed with Spark
  Structured Streaming.
- **Serving, query, analytics**: Elasticsearch, Spark SQL, Kibana dashboards, Spark MLlib, orchestrated
  with Apache Airflow.

## Documentation

| File | Content |
|---|---|
| [`docs/REQUIREMENTS.md`](docs/REQUIREMENTS.md) | Requirements, scope, features, dependencies and critical path |
| [`docs/ASSIGNMENTS.md`](docs/ASSIGNMENTS.md) | Per-member task cards (steps, inputs, outputs, done criteria) |
| [`docs/DATA_INSIGHTS.md`](docs/DATA_INSIGHTS.md) | Data exploration findings (EDA v1) |
| [`docs/README.md`](docs/README.md) | Environment setup and how to run the dev stack |

## Quick start (single machine)

```bash
python3 -m venv venv && venv/bin/pip install -r requirements-dev.txt
cp .env.example .env     # then set the passwords
make up                  # Silo, Kafka, Elasticsearch, Kibana (+ bucket and topics)
make smoke               # Spark <-> Silo and Kafka, ES, Kibana
make up-all              # + Airflow
```

## Triển khai nhiều máy

Mỗi máy nhận một số vai trò: `silo`, `kafka`, `elasticsearch`, `kibana`, `spark` (worker), `airflow`
(kèm Spark master), `simulator`, `crawler`, `stream`, `alerts`, `forecast`, `serving`. Đúng một máy có
`airflow`; `silo`, `kibana`, `simulator`, `serving` chỉ ở một máy (Silo chạy 1 node, không phân tán).
Kafka chạy KRaft (broker + controller) trên mọi máy `kafka`; quorum cố định sau lần dựng đầu, nên đăng
ký đủ máy Kafka (mặc định replication 3, min ISR 2; 1 máy vẫn chạy được với replication 1).

Cổng cần mở giữa các máy (Tailscale/LAN):

| Vai trò | Cổng |
|---|---|
| kafka | 9092 (client), 9093 (controller) |
| elasticsearch | 9200 (HTTP), 9300 (transport) |
| silo | 9000 |
| kibana / simulator / serving | 5601 / 8000 / 8001 |
| airflow (Spark master) | 37077, 38080; driver Spark cần các cổng ngẫu nhiên tới worker |
| spark (worker) | 37078, 38081 |

Luồng lệnh, chạy trong thư mục repo trên từng máy:

```bash
cp .env.example .env                      # mật khẩu dùng chung cho cả cụm
# .env.cluster sinh bởi serving.cluster_plan.render_env (web quản lý cụm)
sudo sysctl -w vm.max_map_count=262144    # máy elasticsearch
scripts/deploy.sh up kafka elasticsearch spark     # bật theo thứ tự phụ thuộc, chờ healthcheck
scripts/deploy.sh status kafka elasticsearch spark # mỗi dòng 1 JSON {role, state, detail}
venv/bin/python scripts/healthcheck.py --skip crawler,stream,lambda,forecast   # kiểm cụm
scripts/deploy.sh drain kafka elasticsearch spark  # trước khi gỡ máy: chuyển shard/partition đi
scripts/deploy.sh down kafka elasticsearch spark   # tắt theo thứ tự ngược, giữ volume
```

Máy `spark`/`airflow` cần chung file `spark-defaults.conf` và thư mục jar (`SPARK_CLUSTER_CONF`,
`SPARK_CLUSTER_JARS` trong `.env`, xem `scripts/spark_cluster.py --help`).

## Development

- `make lint` and `make test` must pass (ruff with PEP 8 rules, pytest).
- Branch from `main` (`feat/…`, `fix/…`, `refactor/…`, `docs/…`), use Conventional Commits, and
  merge through a pull request; `main` is protected.
