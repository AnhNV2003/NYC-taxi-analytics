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
| [`docs/KIBANA_GUIDE.md`](docs/KIBANA_GUIDE.md) | Every dashboard chart with a screenshot and how to read it (Vietnamese); no need to run the system |
| [`docs/README.md`](docs/README.md) | Environment setup and how to run the dev stack |

## Dashboards

![K3 Forecast & Dispatch](docs/figures/dashboards/k3.png)

All nine dashboards, chart by chart: [`docs/KIBANA_GUIDE.md`](docs/KIBANA_GUIDE.md).

## Quick start (single machine)

```bash
python3 -m venv venv && venv/bin/pip install -r requirements-dev.txt
cp .env.example .env     # then set the passwords
make up                  # Silo, Kafka, Elasticsearch, Kibana (+ bucket and topics)
make smoke               # Spark <-> Silo and Kafka, ES, Kibana
make up-all              # + Airflow
```

## Dựng trên host mới (cụm 3 VM)

Host: Ubuntu có NetworkManager, Docker + Compose v2, Multipass, Python ≥ 3.12, Java 17+; khuyến nghị
≥ 12 CPU, ≥ 28 GB RAM, ≥ 150 GB đĩa trống; cần Internet (dữ liệu TLC, Maven Central, Open-Meteo).

```bash
git clone https://github.com/AnhNV2003/NYC-taxi-analytics.git nyc-taxi-analytics
cd nyc-taxi-analytics
scripts/bootstrap.sh prereq venv env spark vms     # có sudo một lần: bridge localbr + systemd unit
setsid nohup scripts/bootstrap.sh > bootstrap.log 2>&1 < /dev/null &   # phần còn lại, chạy nền
```

`scripts/bootstrap.sh` chạy lần lượt các bước, bước nào đã xong thì bỏ qua; lỗi giữa chừng thì chạy lại
đúng lệnh đó. Chạy riêng một bước: `scripts/bootstrap.sh <bước...>`.

| Bước | Việc | Chạy ở |
|---|---|---|
| `prereq` | Kiểm công cụ, CPU, RAM, đĩa | host |
| `venv` | `python3 -m venv venv` + `requirements-dev.txt` | host |
| `env` | `.env` từ `.env.example`, mật khẩu sinh ngẫu nhiên, giá trị cho cụm | host |
| `spark` | `.spark/spark-defaults.conf` (secret mới) + 8 jar connector từ Maven Central (kiểm SHA-1) | host |
| `vms` | `infra/vm/mkvm.sh`: bridge `localbr`, cho phép forward, khoá SSH, 3 VM, pin host key | host |
| `silo` | Silo (S3) trên host, tạo bucket | host |
| `images` | Build `nyc-taxi-app` một lần, chép sang từng VM (`docker save` → `docker load`) | host → VM |
| `dataset` | Tải 9,7 GB parquet TLC + bảng zone | host |
| `bronze` | Nạp 92 tháng lịch sử vào Silo `bronze/historical` | host |
| `simstore` | Build kho simulator `SIM_START → SIM_END`, đẩy truth/portal lên Silo | host |
| `cluster` | `cluster.sh render`, `push all`, `up all` | VM |
| `external` | Thời tiết, ngày lễ, zone (X1, X2) | host |
| `snapshot` | Đăng ký repo snapshot ES trên Silo + SLM hằng đêm; ES trống mà Silo có snapshot thì khôi phục (các bước `batch`, `analytics` sau đó tự bỏ qua) | host |
| `batch` | DAG `lambda_recompute` lần đầu với cutoff = `SIM_START` (B1 → DC6 → B3 → O3 → O4) | VM (Spark) |
| `model` | Dataset DC7 + train LightGBM A2 | host |
| `analytics` | EDA, A1, A5, A7, A9 (chỉ tính khi gold chưa có), đẩy lên ES, import 9 dashboard | host |
| `demo` | `scripts/demo.sh up`: bật cụm, chờ mọi phần cần show sẵn sàng | VM |

Đã kiểm trên cụm hiện có: mọi bước nhận đúng trạng thái và bỏ qua; `venv`, `env`, `spark`, `analytics`
chạy thật. Chưa chạy trọn một lượt từ host trắng, nên chưa có số đo thời gian cho `dataset`, `bronze`,
`batch` lần đầu (toàn bộ lịch sử trên 1 Spark worker) và `analytics`.

Chuyển sang host mới mà không tính lại: chép volume Silo `nyc-taxi-dev_silo-data` (có bronze và
snapshot ES trong `taxi-data/es-snapshots`) rồi chạy `bootstrap.sh`. Cụm cũ còn chạy thì đặt
`ES_SNAPSHOT_READONLY=1` (chỉ một cụm được ghi repo). Cách này chưa chạy thử trên host khác.

## Triển khai nhiều máy

Cụm **tĩnh** 3 VM Multipass (node1–3, bridge `localbr` 10.13.31.0/24), khai báo sẵn trong
`conf/cluster.yaml`: máy, vai trò, `kafka_node_id` cố định, heap từng máy, endpoint Silo trên host
(`http://10.13.31.1:9000`). Kafka KRaft quorum tĩnh 3 voter, topic RF 3 / min ISR 2; Elasticsearch 3 node,
1 replica. Không thêm/gỡ máy tự động: đổi cụm thì sửa file rồi render + push lại. Chi tiết, spec VM và
thứ tự dựng: [docs/CLUSTER_PLAN.md](docs/CLUSTER_PLAN.md).

Vai trò: `kafka`, `elasticsearch`, `logs` (Fluent Bit gom log mọi container vào ES `svc-logs-*`), `kibana`, `spark` (worker), `airflow` (kèm Spark master), `simulator`,
`crawler`, `stream`, `alerts`, `forecast`, `serving`. Silo không phải vai trò VM (chạy trên host, đặt
`SILO_BIND_HOST=10.13.31.1` để VM gọi được).

Chạy trên host `host`:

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
make cluster-ui                                   # trên host, chỉ nghe 127.0.0.1:8010
ssh -N -L 8010:127.0.0.1:8010 host              # từ laptop, rồi mở http://127.0.0.1:8010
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
