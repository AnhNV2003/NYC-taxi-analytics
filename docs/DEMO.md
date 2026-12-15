# Kịch bản demo (D3) trên cụm 3 máy

Thời lượng 12–15 phút. Vai trò máy theo `docs/CLUSTER_PLAN.md`: master (Silo, Kafka, ES, Kibana,
Airflow, serving, console), worker-1 (Kafka, ES, Spark, simulator, stream, alerts), worker-2 (Kafka, ES,
Spark, crawler, forecast). Lệnh chạy trong thư mục repo trên máy được ghi.

Tên container theo project compose `nyc-taxi-cluster`: `nyc-taxi-cluster-<service>-1`
(kiểm lại bằng `docker ps --format '{{.Names}}'` trước buổi demo).

## 0. Checklist trước demo (T−30 phút)

- [ ] `venv/bin/python scripts/healthcheck.py` trên master: mọi dòng `ok`.
- [ ] ES `green`, 3 node: `curl -s <ip-master>:9200/_cat/health?v`.
- [ ] Kafka: topic `raw.*` replication 3, ISR 3/3 (console thẻ Kafka).
- [ ] Spark UI `http://<master>:38080`: 2 worker `ALIVE`.
- [ ] Airflow: lần chạy cuối của `lambda_recompute`, `ml_forecast` thành công; có `batch_cutoff`
      (`curl <ip-master>:8001/lambda/state`).
- [ ] Simulator chạy, `SIM_SPEEDUP=60` (1 giờ dữ liệu = 1 phút thật). Ghi lại giờ ảo bắt đầu: `<<giờ ảo>>`.
- [ ] Tunnel console: `ssh -N -L 8010:127.0.0.1:8010 <master>` → `http://127.0.0.1:8010`.
- [ ] Tunnel Kibana (`5601`) và Airflow; mở sẵn tab: console, Kibana K2, K3, K4, K5, Swagger API
      `http://<master>:8001/docs`.
- [ ] Mở sẵn 3 terminal SSH (master, worker-1, worker-2).
- [ ] Ảnh dự phòng `docs/figures/dashboards/k0.png` … `k8.png` mở sẵn.
- [ ] RAM còn dư trên mỗi máy (`free -g`): `<<đo trên cụm>>`.

## 1. Kịch bản theo thời gian

| Thời điểm | Phần | Thao tác | Khán giả thấy |
|---|---|---|---|
| 0:00–1:30 | Bài toán + kiến trúc | Slide kiến trúc Lambda | 689,093,408 chuyến; 80% lịch sử (đến 2023-08) ở batch, 20% (từ 2023-09-01) phát lại thành 4 nguồn sống |
| 1:30–3:00 | Console tổng quan | Console → tab **Tổng quan** | Thẻ Kafka (3 broker), ES (3 node, `green`), Silo, Spark (2 worker), Airflow (4 DAG), Pipeline (đồng hồ simulator, độ trễ crawler/stream/forecast), tự làm mới 10 giây |
| | | Tab **Máy** | 3 máy, vai trò từng máy, trạng thái `active` |
| 3:00–5:00 | Thu thập → Kafka → stream | Kibana **K4** (crawler & nguồn) | 4 nguồn: REST JSON (Curb), CSV.gz (CMT), SSE XML/JSON (Myle/Helix), HTML (portal); số bản ghi, DLQ, độ trễ crawler |
| | | Kibana **K2** (real-time), refresh 10 s | Số chuyến zone × giờ tăng theo đồng hồ ảo; bản đồ nhu cầu đổi mỗi phút thật |
| 5:00–7:00 | Lambda qua `batch_cutoff` | `curl <master>:8001/lambda/state`; Kibana **K5** | `batch_cutoff` hiện tại; alias `zone-demand` = batch (`< cutoff`) + realtime (`≥ cutoff`), không đếm trùng |
| | | Master: `make check-lambda` | Số ô zone–giờ quanh cutoff khớp giữa API và alias |
| 7:00–9:00 | Dự báo + điều xe (A2/A4) + drift (O6) | Kibana **K3**; `curl '<master>:8001/dispatch/top'` | Dự báo 1–3 giờ tới mỗi zone, Top 10 zone cần điều xe; WAPE dự báo vs thực tế theo giờ (O6). Nêu số offline: WAPE holdout 13,96% (h+1) so với 18,59% của trung bình 4 tuần |
| 9:00–13:00 | Chịu lỗi (M7) | Mục 2 | Hệ thống vẫn chạy khi mất từng thành phần |
| 13:00–14:30 | Chứng minh không mất dữ liệu | Mục 3 | C5 đối soát 0 thiếu / 0 thừa (hoặc giải thích phần lệch), healthcheck xanh |
| 14:30–15:00 | Kết | Slide tổng kết | |

## 2. Chịu lỗi (M7): mỗi lần tắt 1 thành phần

Làm lần lượt, bật lại trước khi tắt cái tiếp theo. Ghi giờ thật mỗi lần tắt/bật để đối soát.

| # | Tắt | Lệnh tắt (máy) | Khán giả thấy | Bật lại | Vì sao không mất dữ liệu |
|---|---|---|---|---|---|
| 1 | 1 broker Kafka | worker-1: `docker stop nyc-taxi-cluster-kafka-1` | Console thẻ Kafka: 2/3 broker, partition under-replicated; K2 vẫn cập nhật | worker-1: `scripts/deploy.sh up kafka` | replication 3, `min.insync.replicas=2`: producer vẫn ghi được, broker bật lại tự bắt kịp ISR |
| 2 | 1 node ES | worker-2: `docker stop nyc-taxi-cluster-elasticsearch-1` | ES `yellow`, 2 node; Kibana và API vẫn trả lời | worker-2: `scripts/deploy.sh up elasticsearch` | 1 replica mỗi index (`ES_REPLICAS=1`), replica được promote; về `green` sau khi node quay lại (thời gian: `<<đo trên cụm>>`) |
| 3 | 1 Spark worker | worker-2: `docker stop nyc-taxi-cluster-spark-worker-1` (nên làm khi DAG `lambda_recompute` đang chạy, trigger trên Airflow) | Spark UI: worker `DEAD`, task chạy lại trên worker còn lại; DAG vẫn xong | worker-2: `scripts/deploy.sh up spark` | Spark tự chạy lại task mất; đã thử trên 2 máy: job vẫn đủ 72 partition, cùng checksum (`docs/DATA_INSIGHTS.md`) |
| 4 | Crawler | worker-2: `docker stop nyc-taxi-cluster-crawler-1` | Console: độ trễ crawler tăng; K4 đứng; K2 chững lại | worker-2: `scripts/deploy.sh up crawler` | Crawler lưu vị trí đọc (cursor, file, `Last-Event-ID`) ngoài máy; nguồn giữ dữ liệu: G1 72 giờ ảo, G2 7 ngày ảo, **G3 chỉ 1 giờ ảo** = 1 phút thật ở 60× |

**Chú ý crawler:** container `crawler` chạy cả 4 crawler (mỗi nguồn một thread), nên tắt nó là tắt cả 4.
Giữ thời gian tắt **dưới 1 phút thật** (giới hạn replay G3 ở `SIM_SPEEDUP=60`); tắt lâu hơn sẽ mất dữ
liệu Myle/Helix thật, đúng như đặc tả nguồn. Muốn chỉ tắt 1 nguồn thì cần chạy crawler với `--only`.

Thao tác tương đương qua console: chưa có nút tắt/bật từng container; dùng terminal như trên. Nút
"Triển khai lại" trên tab Máy chạy lại `deploy.sh up` cho máy ở trạng thái `Lỗi`.

## 3. Chứng minh không mất dữ liệu

1. Đợi crawler bắt kịp (console: độ trễ crawler về mức trước khi tắt).
2. Master: `make reconcile FROM=kafka UNTIL=<giờ ảo hiện tại, ISO>` (C5).
   Kỳ vọng: mỗi nguồn 0 thiếu, 0 thừa so với ground truth; bản ghi hỏng có chủ đích nằm ở DLQ
   (`raw.dlq`). Tham chiếu dev: lượt phát lại 00:00–04:00 ngày 01/09/2023 cho 0 thiếu/0 thừa mỗi nguồn,
   4 chuyến Curb vào DLQ như dự kiến.
3. `venv/bin/python scripts/healthcheck.py`: Kafka ISR đủ, ES `green`, Spark đủ worker, crawler
   `/health`, `lambda-state`.
4. `make check-lambda`: alias và API vẫn khớp quanh `batch_cutoff`.

Kết quả trên cụm: `<<C5 trên cụm: thiếu/thừa theo nguồn>>`, `<<thời gian ES về green>>`,
`<<thời gian Kafka ISR đủ lại>>`.

## 4. Phương án dự phòng

| Sự cố | Xử lý |
|---|---|
| Kibana chậm/không mở | Dùng ảnh `docs/figures/dashboards/k*.png` + `curl` Query API (`/demand`, `/kpi`, `/forecast`, `/dispatch/top`) |
| K2 không tăng | Kiểm console thẻ Pipeline: đồng hồ simulator; `scripts/deploy.sh status simulator stream` trên worker-1 |
| Node không quay lại sau khi bật | `scripts/deploy.sh status <vai-trò>`; xem `docker logs`; bỏ qua bước đó, nói kết quả đã kiểm thử trước |
| ES đỏ (`red`) | Không tắt thêm node; bật lại node vừa tắt rồi đợi `green` |
| Máy OOM | Tắt `forecast`/`alerts` trên máy đó (`scripts/deploy.sh down forecast alerts`), demo tiếp phần còn lại |
| Mất mạng tới cụm | Chiếu video quay buổi tổng duyệt: `<<đường dẫn video>>` |

Tổng duyệt trước ngày demo ít nhất 1 lần, ghi lại số đo vào `docs/REPORT.md` mục 10.
