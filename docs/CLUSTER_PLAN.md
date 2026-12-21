# Kế hoạch cụm 3 máy tĩnh (M1, M2, M3)

Cụm cố định 3 VM Multipass trên `host`. Không thêm/gỡ máy tự động: mọi máy, vai trò, Kafka node id
và heap khai báo sẵn trong **`conf/cluster.yaml`** (nguồn sự thật duy nhất). Đổi cụm = sửa file,
render lại, `push` lại.

## 1. Máy và vai trò

| VM | IP (bridge `localbr`) | RAM | Vai trò | Heap |
|---|---|---|---|---|
| node1 | 10.13.31.11 | 7 GB | `kafka, elasticsearch, logs, kibana, airflow` (+ Spark master) | ES 900m, Kafka 512m, Spark driver Airflow 768m |
| node2 | 10.13.31.12 | 6 GB | `kafka, elasticsearch, stream, alerts, forecast, serving` | ES 900m, Kafka 512m, stream `local[2]` 768m |
| node3 | 10.13.31.13 | 6 GB | `kafka, elasticsearch, spark, simulator, crawler` | ES 1g, Kafka 512m, Spark worker 1280m (container 2304m) |
| host `host` | 10.13.31.1 | – | **Silo** (project `nyc-taxi-dev`, service `silo`) + web console | – |

- **Silo không phải vai trò VM**: dữ liệu đã có trên host, VM gọi `MINIO_ENDPOINT=http://10.13.31.1:9000`
  (`cluster.silo_endpoint`). Mặc định dev compose chỉ bind `127.0.0.1:9000`; đặt trong `.env` của host
  `SILO_BIND_HOST=10.13.31.1` rồi `docker compose -f docker/compose.dev.yaml up -d silo`. Lưu ý: khi đó
  cổng 9000 chỉ nghe trên `10.13.31.1`, không còn trên loopback, nên script chạy trên host phải dùng
  `MINIO_ENDPOINT=http://10.13.31.1:9000`. Không đặt thì hành vi cũ giữ nguyên.
- Kafka: KRaft broker + controller trên cả 3 máy, **quorum tĩnh** `controller.quorum.voters =
  1@10.13.31.11:9093,2@10.13.31.12:9093,3@10.13.31.13:9093`, image tự format volume lần đầu. Topic `raw.*`
  tạo lúc `up kafka` đầu tiên với RF 3, `min.insync.replicas=2` (tắt 1 broker vẫn ghi được).
- Elasticsearch: 3 node master-eligible, `ES_REPLICAS=1` (tắt 1 node: `yellow`, không mất dữ liệu).
- Log tập trung (`logs`): mục 8.
- Spark: master trên node1 (đi cùng `airflow`), worker trên node3. Trần RAM từng container và lý do:
  `docs/CLUSTER_TUNING.md`.

### Spec VM Multipass

`infra/vm/mkvm.sh` (gọi từ `scripts/bootstrap.sh vms`) dựng toàn bộ, chạy lại an toàn:

- Bridge `localbr` (NetworkManager, host 10.13.31.1/24, không gắn card mạng thật) và
  `localbr-forward.service` mở FORWARD cho bridge (Docker đặt policy DROP).
- Khoá `~/.ssh/taxi_cluster`; VM Ubuntu 24.04: node1 4 vCPU/7G/40G, node2–3 4 vCPU/6G/35G
  (đổi bằng `VM_SPEC_<node>="<vCPU> <RAM> <disk>"`).
- Cloud-init `infra/vm/cloud-init.yaml`: IP tĩnh theo `conf/cluster.yaml` (netplan khớp MAC), Docker +
  Compose v2, `vm.max_map_count=262144` cho Elasticsearch.
- Pin host key của VM vào `deploy/known_hosts` qua `multipass exec` (kênh tin cậy), rồi kiểm SSH + Docker.

## 2. Ràng buộc (`serving.cluster_plan.validate`)

| Ràng buộc | Lý do |
|---|---|
| `airflow`, `kibana`, `logs`, `serving`, `simulator`: đúng 1 máy | Dịch vụ đơn |
| Đúng 3 máy `kafka`, `kafka_node_id` dương, không trùng | 3 voter KRaft tĩnh |
| ≥ 3 máy `elasticsearch` | Chịu lỗi 1 máy, giữ quorum master |
| `1 ≤ min_isr < replication ≤ số broker`; `replicas < số node ES` | Tắt 1 máy vẫn ghi/đọc được |
| Heap dạng `512m`/`1g`; vai trò phải thuộc danh sách | Tránh lỗi gõ |

Lỗi trả về bằng tiếng Việt, ví dụ `Vai trò kibana phải có đúng 1 máy (đang có 2).`

## 3. Lệnh

Chạy trên host `host`, trong thư mục repo:

```bash
PYTHONPATH=src venv/bin/python -m serving.cluster_plan check conf/cluster.yaml
scripts/cluster.sh render                 # deploy/<node>/.env.cluster (deploy/ không commit)
scripts/cluster.sh push all               # pin host key + chép code, .env, .env.cluster qua SSH
scripts/cluster.sh up all                 # kafka+elasticsearch song song cả 3 máy, rồi phần còn lại
scripts/cluster.sh status all             # deploy.sh status trên từng máy (JSON mỗi vai trò)
scripts/cluster.sh down node2 kafka       # tắt 1 vai trò trên 1 máy
scripts/cluster.sh up node2 kafka         # bật lại
venv/bin/python scripts/healthcheck.py --cluster-env deploy/node1/.env.cluster
```

SSH: khoá `~/.ssh/taxi_cluster` (`CLUSTER_SSH_KEY`), user `ubuntu` (`CLUSTER_SSH_USER`), repo ở
`~/nyc-taxi-analytics` trên VM (`CLUSTER_REMOTE_DIR`). Trên VM chỉ dùng `scripts/deploy.sh up|down|status
<vai-trò...>`.

**Pin host key**: lần `push` đầu, `ssh-keyscan` ghi khoá ed25519 của VM vào `deploy/known_hosts` và in
fingerprint. Đối chiếu ngay với `multipass exec node1 -- ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub`;
lệch thì xoá dòng đó và dừng lại. Sau đó `cluster.sh` và web console bắt buộc khớp khoá đã pin
(`StrictHostKeyChecking=yes`, paramiko `RejectPolicy`). Tạo lại VM thì xoá dòng cũ bằng
`ssh-keygen -R <ip> -f deploy/known_hosts`.

**Image**: VM build `nyc-taxi-app:dev`/`nyc-taxi-airflow:dev` từ code đã push (compose có `build`); image
Spark `nyc-taxi-app:spark-4.3.0` phải chép từ host: `docker save nyc-taxi-app:spark-4.3.0 | ssh -i
~/.ssh/taxi_cluster ubuntu@10.13.31.12 docker load` (node1–3). `push` chép kèm `.spark/` (cấu hình + jar
Spark), `dataset/reference` và `dataset/sim_store`.

## 4. Thứ tự dựng

1. Host: `SILO_BIND_HOST=10.13.31.1` trong `.env`, bật lại `silo`; kiểm `curl 10.13.31.1:9000/minio/health/live`.
2. `scripts/cluster.sh render && scripts/cluster.sh push all`.
3. `scripts/cluster.sh up all`: bước 1 bật `kafka elasticsearch` trên node1–3 **song song** (quorum KRaft
   và ES cần đa số máy cùng lên; `up kafka` chờ đủ 3 broker rồi tạo topic), bước 2 lần lượt node1
   (`kibana airflow serving`), node2, node3.
4. Kiểm: `scripts/cluster.sh status all`, healthcheck, web console.

Trong một máy, `deploy.sh` luôn bật theo `kafka → elasticsearch → logs → kibana → spark → airflow → simulator →
crawler → stream → alerts → forecast → serving`.

## 5. Web console

```bash
make cluster-ui                                  # trên host, nghe 127.0.0.1:8010
ssh -N -L 8010:127.0.0.1:8010 host             # từ laptop, mở http://127.0.0.1:8010
```

- **Tổng quan**: thẻ Kafka, ES, Kibana, Silo, Spark, Airflow, Pipeline; địa chỉ lấy từ `conf/cluster.yaml`.
- **Máy**: 3 máy từ `conf/cluster.yaml`; **Kiểm tra** chạy `deploy.sh status` qua SSH; nút **Bật/Tắt**
  từng vai trò (`deploy.sh up|down <vai-trò>`) cho demo M7.
- **Thao tác**: log các lần bật/tắt (trong bộ nhớ, mất khi restart console); mỗi máy một thao tác một lúc.
- Bảo mật: chỉ loopback + TrustedHost, ghi phải cùng origin, CSP `default-src 'self'`, SSH chỉ tới host
  key đã pin trong `deploy/known_hosts`. Container mount `~/.ssh/taxi_cluster` chỉ đọc
  (`CLUSTER_SSH_KEY_FILE` để đổi).
- Airflow trong cụm chỉ nghe `127.0.0.1:8080` trên node1, nên thẻ Airflow báo lỗi kết nối; xem Airflow
  qua `ssh -L 8080:127.0.0.1:8080 ubuntu@10.13.31.11`.

## 6. Cổng giữa các máy (chỉ trong `localbr`)

| Vai trò | Cổng | Máy |
|---|---|---|
| kafka | 9092, 9093 | node1–3 |
| elasticsearch | 9200, 9300 | node1–3 |
| kibana / serving | 5601 / 8001 | node1 / node2 |
| logs (Fluent Bit forward) | 24224 | node1 |
| Spark master | 37077, 38080 | node1 |
| simulator | 8000 | node3 |
| Spark worker | 37078, 38081 + cổng ngẫu nhiên driver ↔ executor | node3 |
| silo | 9000 | host 10.13.31.1 |

## 7. Kiểm tra sau khi dựng

| Kiểm tra | Lệnh | Kỳ vọng |
|---|---|---|
| Vai trò | `scripts/cluster.sh status all` | mọi dòng `running` |
| Kafka | `healthcheck.py` (`kafka-cluster`) | 3 broker, topic `raw.*` RF 3, ISR đủ |
| Elasticsearch | `curl 10.13.31.11:9200/_cat/health?v` | `green`, 3 node |
| Spark | `http://10.13.31.11:38080` | 1 worker `ALIVE` |
| RAM | `multipass info --all`, `docker stats` trên VM | node1 5,1/6,9 GB; node2 3,9/5,9 GB; node3 3,2/5,9 GB (`free -m`, đủ dịch vụ, không có job batch) |

> Ghi chú: simulator + alerts chuyển từ node2 sang node3 vì executor batch trên node2 bị OOM
> (stream `local[2]` chiếm ~1,75 GB RSS). Executor batch 1536m.

## 8. Log tập trung (Fluent Bit)

Mọi container trên 3 máy ghi log qua driver `fluentd` của Docker (anchor `x-fluentd` trong
`docker/cluster/compose.roles.yaml`) về Fluent Bit trên máy vai trò `logs`
(`LOG_ADDRESS=10.13.31.11:24224`), rồi Fluent Bit ghi vào ES index `svc-logs-YYYY.MM.DD`.

| Thành phần | Cấu hình | Lý do (theo tài liệu) |
|---|---|---|
| Driver Docker | `fluentd-async`, `mode: non-blocking`, `max-buffer-size: 4m`, `fluentd-sub-second-precision` | Máy log tắt thì container vẫn chạy; đầy đệm thì bỏ log, không treo ứng dụng |
| Tag | `<node>.{{.Name}}` → lua `split.lua` tách trường `node`, `service` | Lọc theo máy/dịch vụ trên Kibana |
| Input forward | `storage.type: filesystem`, `net.io_timeout: 0s` | ES lỗi thì đệm ra đĩa (volume `log-buffer`); không đóng kết nối rảnh của container ít log (mặc định 600s) |
| Output es | `suppress_type_name`, `buffer_size: 8M`, `retry_limit: no_limits`, `storage.total_limit_size: 256M` | ES 8+ bỏ mapping type; phản hồi bulk lớn theo số bản ghi (512k mặc định không đủ) |
| ES | ILM `svc-logs` xoá sau 3 ngày, template 1 shard (`deploy.sh` → `log_index`) | Không rollover nên tuổi tính từ ngày tạo index |

- Xem log: Kibana Discover "Log dịch vụ (cả cụm)" (`scripts/demo.sh links`), lọc `service:stream`,
  `source:stderr`. `docker logs` trên từng máy vẫn dùng được (dual logging của Docker).
- Đo thực tế: Fluent Bit 13–36 MiB / trần 128 MiB; lúc bật cả cụm ~100 dòng/s (Kafka khởi động), chạy
  ổn định ~1,5 dòng/s (chủ yếu Airflow), ~130 nghìn dòng ≈ 40 MB/ngày tính cả replica.
- Restart Fluent Bit: chunk đang ghi dở lúc dừng báo `format check failed` và bị bỏ (vài giây log);
  chunk đã đóng trên đĩa được gửi tiếp.
- Container `fluent-bit` tự ghi log bằng `json-file` (không gửi log của chính nó vào chính nó).

## 9. Snapshot Elasticsearch lên Silo

Repository `silo` kiểu `s3` trỏ vào `s3://taxi-data/es-snapshots` (`src/taxi/jobs/es_snapshot.py`).

| Thành phần | Cấu hình | Lý do (theo tài liệu Elastic) |
|---|---|---|
| Client S3 | `s3.client.default.endpoint/region/path_style_access` trong env ES (compose) | Cấu hình node, phải restart; Silo cần region đặt tay và path style |
| Khoá | `access_key`, `secret_key` ghi keystore trong container, `reload_secure_settings` (`deploy.sh` → `es_keystore`) | Secure setting reloadable, không restart; container tạo lại thì `up elasticsearch` ghi lại |
| Kiểm Silo | `es_snapshot analyze` (repository analysis bản nhỏ) | Elastic chỉ hỗ trợ kho tương thích S3 đầy đủ, kiểm bằng API này |
| SLM `nightly` | 19:00 UTC (02:00 VN), index dự án (`*,-.*,-ilm-history-*,-svc-logs-*`), global state + feature `kibana`, giữ 7 ngày (2–7 bản) | Saved objects Kibana nằm trong system index, chỉ lấy qua feature state |

```bash
python -m taxi.jobs.es_snapshot take             # chụp ngay theo policy
python -m taxi.jobs.es_snapshot list
python -m taxi.jobs.es_snapshot restore --test   # khôi phục sang restored-*, so số doc, rồi xoá
python -m taxi.jobs.es_snapshot restore          # cụm mới/trống: index + alias + template + Kibana
```

- `--test` không lấy alias (alias khôi phục sẽ trỏ thêm vào `restored-*`), replica 0, mặc định bỏ
  `batch-od_daily-*`, `batch-zone_hourly_demand-*` (lớn nhất) cho nhẹ đĩa; đổi bằng `--indices`.
- Không lấy index/data stream nội bộ (tên bắt đầu `.`, `ilm-history-*`): cụm mới tự tạo, restore sẽ báo
  trùng tên index đang mở. Saved objects Kibana đi qua feature state `kibana`.
- Snapshot không chứa keystore và file cấu hình node; cụm mới dựng bằng `cluster.sh` trước rồi mới restore.
- Chỉ một cụm được ghi một repository; cụm thứ hai đăng ký `setup --readonly`.
- Đo ngày 21/12/2026: repository analysis đạt; snapshot đầu 9,7 GB mất 3,1 phút, các lần sau
  (incremental, 55 index) 1 s; restore thử 37 index nhỏ (2,94 triệu doc) 9 s, `batch-zone_hourly_demand`
  12,4 triệu doc 58 s, số doc khớp. Restore toàn bộ lên cụm mới chưa chạy thử.
