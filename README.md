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

Cụm **tĩnh** 3 VM Multipass (node1–3, bridge `localbr` 10.13.31.0/24), khai báo sẵn trong
`conf/cluster.yaml`: máy, vai trò, `kafka_node_id` cố định, heap từng máy, endpoint Silo trên host
(`http://10.13.31.1:9000`). Kafka KRaft quorum tĩnh 3 voter, topic RF 3 / min ISR 2; Elasticsearch 3 node,
1 replica. Không thêm/gỡ máy tự động: đổi cụm thì sửa file rồi render + push lại. Chi tiết, spec VM và
thứ tự dựng: [docs/CLUSTER_PLAN.md](docs/CLUSTER_PLAN.md).

Vai trò: `kafka`, `elasticsearch`, `kibana`, `spark` (worker), `airflow` (kèm Spark master), `simulator`,
`crawler`, `stream`, `alerts`, `forecast`, `serving`. Silo không phải vai trò VM (chạy trên host, đặt
`SILO_BIND_HOST=10.13.31.1` để VM gọi được).

Chạy trên host `vinlap`:

```bash
scripts/cluster.sh render              # conf/cluster.yaml -> deploy/<node>/.env.cluster
scripts/cluster.sh push all            # pin host key (deploy/known_hosts), chép code + .env + .env.cluster
scripts/cluster.sh up all              # kafka + elasticsearch cả 3 máy song song, rồi phần còn lại
scripts/cluster.sh status all          # mỗi dòng 1 JSON {role, state, detail}
scripts/cluster.sh down node2 kafka    # tắt 1 vai trò (demo chịu lỗi); `up node2 kafka` để bật lại
```

Trên từng VM, `scripts/deploy.sh up|down|status <vai-trò...>` đọc `.env` + `.env.cluster`.

### Web quản lý cụm (console)

```bash
make cluster-ui                                   # trên vinlap, chỉ nghe 127.0.0.1:8010
ssh -N -L 8010:127.0.0.1:8010 vinlap              # từ laptop, rồi mở http://127.0.0.1:8010
```

- **Tổng quan**: thẻ Kafka, Elasticsearch, Kibana, Silo, Spark, Airflow, Pipeline; tự làm mới 10 giây
  (`serving.cluster_health`, dùng chung với `scripts/healthcheck.py`).
- **Máy**: 3 máy từ `conf/cluster.yaml`, trạng thái vai trò qua `deploy.sh status` (SSH), nút **Bật/Tắt**
  từng vai trò trên từng máy cho demo M7.
- **Thao tác**: log bật/tắt trong bộ nhớ, mỗi máy một thao tác một lúc.
- SSH bằng khoá `~/.ssh/taxi_cluster`, user `ubuntu`, chỉ tới host key đã pin trong `deploy/known_hosts`.

## Development

- `make lint` and `make test` must pass (ruff with PEP 8 rules, pytest).
- Branch from `main` (`feat/…`, `fix/…`, `refactor/…`, `docs/…`), use Conventional Commits, and
  merge through a pull request; `main` is protected.
