# Kế hoạch cụm 3 máy (M1, M2, M3)

Phân vai trò cho đúng 3 máy: 1 master + 2 worker. Quy tắc lấy từ `src/serving/cluster_plan.py`,
`docker/cluster/compose.roles.yaml`, `scripts/deploy.sh` và README (mục "Triển khai nhiều máy").

## 1. Giả định

- Mỗi worker có khoảng **16 GB RAM**, ≥ 4 CPU, ≥ 100 GB đĩa trống. Master có ít nhất cấu hình như worker
  (master giữ Silo, Airflow, Kibana và web quản lý). Số thật điền ở bảng kiểm kê (mục 7).
- 3 máy thấy nhau qua Tailscale (hoặc cùng LAN), đồng bộ giờ bằng NTP.
- Cả 3 máy chạy Docker + Docker Compose v2, có repo ở `~/nyc-taxi-analytics` (console tự chép code khi
  thêm máy).

## 2. Ràng buộc từ `cluster_plan.py`

| Ràng buộc | Hệ quả cho cụm 3 máy |
|---|---|
| `SINGLETON_ROLES = airflow, kibana, simulator, serving, silo` | Mỗi vai trò này đúng 1 máy |
| Kafka KRaft: mọi máy `kafka` là broker + controller, quorum tĩnh, node id theo thứ tự hostname | **Đăng ký đủ 3 máy Kafka trước lần `up` đầu tiên**. Sau đó không thêm/bớt broker được nếu không dựng lại Kafka (`deploy.sh down kafka` mọi máy, xoá volume `kafka-data`, `up` lại) |
| `kafka_settings(3)` | replication 3, `min.insync.replicas` 2: chịu được tắt 1 broker |
| `ES_REPLICAS = min(1, số node − 1)` | 3 node ES → 1 replica mỗi index; tắt 1 node vẫn đủ dữ liệu (cụm `yellow` rồi về `green`) |
| `spark` cần máy `airflow` đăng ký trước | Master (chạy `airflow` + Spark master) phải có trước khi thêm worker có `spark` |
| `check_remove` | Không gỡ được máy duy nhất giữ vai trò singleton; gỡ broker đã dựng thì phải dựng lại Kafka |

## 3. Phân vai trò

| Máy | Vai trò (`NODE_ROLES`) | Ghi chú |
|---|---|---|
| **master** | `silo, kafka, elasticsearch, kibana, airflow, serving` + web console (`make cluster-ui`) | `airflow` kéo theo Spark master (`spark-master`, 37077/38080). Khai báo bằng `CLUSTER_MASTER_ROLES` + `CLUSTER_MASTER_ADDRESS` |
| **worker-1** | `kafka, elasticsearch, spark, simulator, stream, alerts` | Simulator đứng "bên ngoài" hệ thống; stream (S2) và alerts (S3) đọc Kafka |
| **worker-2** | `kafka, elasticsearch, spark, crawler, forecast` | Crawler ở máy khác simulator nên kéo dữ liệu qua mạng thật; forecast (O8) |

Lý do: 3 broker Kafka và 3 node ES rải đều 3 máy (tắt bất kỳ 1 máy vẫn còn quorum/replica); master
không chạy Spark worker để chừa RAM cho Silo, Airflow, Kibana.

### Ngân sách RAM (worker 16 GB)

Chỉ các con số có trong cấu hình; phần còn lại đo trên cụm.

| Thành phần | Cấu hình hiện có | Đo thực tế |
|---|---|---|
| Elasticsearch | `ES_HEAP=2g` (`.env.example`) | `<<đo trên cụm>>` |
| Spark worker | `SPARK_WORKER_MEMORY=3g`, trần container `SPARK_WORKER_CONTAINER_MEMORY=6g`, 2 core, scratch tmpfs 2g | `<<đo trên cụm>>` |
| Spark master (master) | `mem_limit: 2g` | `<<đo trên cụm>>` |
| Kafka, simulator, crawler, stream, alerts, forecast | chưa có giới hạn | `<<đo trên cụm>>` |

Gợi ý cho worker 16 GB: giữ mặc định, có thể nâng `SPARK_WORKER_CORES=4`, `SPARK_WORKER_MEMORY=6g`,
`SPARK_WORKER_CONTAINER_MEMORY=10g` (cấu hình đã dùng cho worker phụ khi thử Spark Standalone, xem
`docs/DATA_INSIGHTS.md`) nếu `docker stats` còn dư.

### Phương án máy yếu (~8 GB RAM)

- `ES_HEAP=1g`, `SPARK_WORKER_MEMORY=2g`, `SPARK_WORKER_CONTAINER_MEMORY=3g`, `SPARK_WORKER_SCRATCH=1g`.
- Chuyển `stream`/`forecast` sang máy mạnh nhất; máy yếu chỉ giữ `kafka, elasticsearch, spark`
  (vẫn phải đủ 3 Kafka + 3 ES để demo chịu lỗi).
- Nếu master yếu: bật Airflow chỉ khi chạy DAG, B3 chạy local (đã đo nhanh hơn Standalone qua tunnel,
  xem `docs/DATA_INSIGHTS.md`).

## 4. Mạng và hệ điều hành

Cổng mở giữa 3 máy (chỉ trong Tailscale/LAN, không mở ra Internet):

| Vai trò | Cổng | Máy |
|---|---|---|
| kafka | 9092 (client), 9093 (controller) | cả 3 |
| elasticsearch | 9200 (HTTP), 9300 (transport) | cả 3 |
| silo | 9000 | master |
| kibana / serving | 5601 / 8001 | master |
| simulator | 8000 | worker-1 |
| Spark master | 37077, 38080 | master |
| Spark worker | 37078, 38081 + cổng ngẫu nhiên driver ↔ executor | worker-1, worker-2 |
| Web console | `127.0.0.1:8010`, chỉ qua SSH tunnel | master |

- Tailscale: dùng IP `100.x` làm `address` khi đăng ký máy; Kafka quảng bá `NODE_ADDRESS:9092`, nên IP
  phải là IP mà mọi máy khác gọi tới được. Không trộn IP LAN và Tailscale trong cùng cụm.
- Driver Spark mở cổng ngẫu nhiên: trên Tailscale không cần mở firewall riêng; trên LAN cho phép toàn bộ
  TCP giữa 3 IP.
- Mọi máy có `elasticsearch`: `sudo sysctl -w vm.max_map_count=262144` (thêm vào `/etc/sysctl.conf`
  để giữ sau khi khởi động lại).
- Đồng bộ giờ: `timedatectl` phải báo `System clock synchronized: yes` trên cả 3 máy.
- Master: tắt dev stack 1 máy (`make down`) trước khi bật vai trò cụm, tránh trùng cổng 9092/9200/9000.

## 5. Thứ tự dựng

**Lưu ý quan trọng (đã đọc code console):** master được coi là `deployed` ngay khi đặt
`CLUSTER_MASTER_ROLES`, và mỗi lần "Thêm máy" trên console triển khai ngay (`deploy.sh up`). Vì vậy
`check_add` sẽ **chặn** máy thứ 2/3 có vai trò `kafka` ("Quorum KRaft đã cố định"). Console hiện chưa có
bước "đăng ký mà chưa triển khai", nên không dựng được quorum 3 broker hoàn toàn qua console. Chọn một
trong hai cách:

**Cách A (khuyến nghị, dùng code hiện có):** dựng Kafka + ES bằng tay, console chỉ để xem tổng quan.

1. Trên master: sinh `.env.cluster` cho cả 3 máy từ cùng một danh sách node:

   ```bash
   venv/bin/python - <<'PY'
   from serving.cluster_plan import render_env
   nodes = [
       {"hostname": "<master>", "address": "<ip-master>",
        "roles": ["silo", "kafka", "elasticsearch", "kibana", "airflow", "serving"]},
       {"hostname": "<worker-1>", "address": "<ip-w1>",
        "roles": ["kafka", "elasticsearch", "spark", "simulator", "stream", "alerts"]},
       {"hostname": "<worker-2>", "address": "<ip-w2>",
        "roles": ["kafka", "elasticsearch", "spark", "crawler", "forecast"]},
   ]
   for n in nodes:
       open(f".env.cluster.{n['hostname']}", "w").write(render_env(nodes, n))
   PY
   ```

2. Chép repo, `.env` (chung mật khẩu, quyền 600) và `.env.cluster.<host>` → `.env.cluster` sang từng máy.
3. Trên **cả 3 máy, gần như cùng lúc**: `scripts/deploy.sh up kafka elasticsearch` (Kafka chờ đủ quorum).
4. Master: `scripts/deploy.sh up silo kibana airflow`; worker: `scripts/deploy.sh up spark`.
5. Worker-1: `scripts/deploy.sh up simulator stream alerts`; worker-2: `scripts/deploy.sh up crawler forecast`.
6. Master: `scripts/deploy.sh up serving`, rồi
   `venv/bin/python scripts/healthcheck.py` (lần đầu thêm `--skip crawler,stream,lambda,forecast`).

**Cách B (nếu kịp sửa console):** thêm chế độ đăng ký cả 3 máy rồi mới triển khai Kafka một lượt; khi đó
thứ tự trên console là: master (đặt `CLUSTER_MASTER_ROLES`) → worker-1 → worker-2, mỗi máy theo các bước
IP + SSH → fingerprint → tài nguyên → vai trò → `check_add` → triển khai.

Thứ tự bật vai trò trong một máy luôn theo `ROLE_ORDER`:
`silo → kafka → elasticsearch → kibana → spark → airflow → simulator → crawler → stream → alerts →
forecast → serving` (deploy.sh tự sắp).

## 6. Kiểm tra sau khi dựng

| Kiểm tra | Lệnh | Kỳ vọng |
|---|---|---|
| Trạng thái vai trò | `scripts/deploy.sh status <vai-trò...>` trên từng máy | mọi dòng `running` |
| Kafka | `healthcheck.py` (Kafka ISR) | 3 broker, topic `raw.*` replication 3, ISR đủ |
| Elasticsearch | `curl <ip>:9200/_cat/health?v` | `green`, `node.total` = 3 |
| Spark | `http://<master>:38080` | 2 worker `ALIVE` |
| Pipeline | console tab Tổng quan | đồng hồ simulator chạy, độ trễ crawler/stream/forecast trong ngưỡng |

## 7. Kiểm kê máy (M1), điền trước khi dựng

| Vai trò | Hostname | IP Tailscale | IP LAN | RAM | CPU (core) | Đĩa trống | OS | Docker / Compose | `vm.max_map_count` | NTP sync |
|---|---|---|---|---|---|---|---|---|---|---|
| master | | | | | | | | | | |
| worker-1 | | | | | | | | | | |
| worker-2 | | | | | | | | | | |

Lệnh lấy số trên mỗi máy:

```bash
hostname; tailscale ip -4; hostname -I
free -g | awk '/Mem/{print $2" GB"}'; nproc; df -h ~ | tail -1
. /etc/os-release && echo "$PRETTY_NAME"
docker --version; docker compose version
sysctl vm.max_map_count; timedatectl | grep synchronized
```
