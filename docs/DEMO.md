# Kịch bản demo (D3) trên cụm 3 máy

Thời lượng 12–15 phút. Vai trò máy theo `conf/cluster.yaml` / `docs/CLUSTER_PLAN.md`: node1 (Kafka, ES,
Kibana, Airflow + Spark master, serving), node2 (Kafka, ES, Spark worker, stream), node3
(Kafka, ES, Spark worker, simulator, crawler, alerts, forecast); host `vinlap` giữ Silo và web console. Lệnh `scripts/cluster.sh`
chạy trên `vinlap` trong thư mục repo.

Tên container theo project compose `nyc-taxi-cluster`: `nyc-taxi-cluster-<service>-1`
(kiểm lại bằng `docker ps --format '{{.Names}}'` trước buổi demo).

## 0. Checklist trước demo (T−30 phút)

- [ ] `venv/bin/python scripts/healthcheck.py` trên vinlap (`--cluster-env deploy/node1/.env.cluster`): mọi dòng `ok`.
- [ ] ES `green`, 3 node: `curl -s 10.13.31.11:9200/_cat/health?v`.
- [ ] Kafka: topic `raw.*` replication 3, ISR 3/3 (console thẻ Kafka).
- [ ] Spark UI `http://10.13.31.11:38080`: 2 worker `ALIVE`.
- [ ] Airflow: lần chạy cuối của `lambda_recompute`, `ml_forecast` thành công; có `batch_cutoff`
      (`curl 10.13.31.11:8001/lambda/state`).
- [ ] Simulator chạy, `SIM_SPEEDUP=40` (1 giờ dữ liệu = 1,5 phút thật). Kho giả lập có dữ liệu tới 2023-09-22 (`SIM_END`), đồng hồ chạy thêm 72 giờ ảo để công bố nốt.
      Tắt simulator bằng `scripts/cluster.sh down node3 simulator` thì đồng hồ dừng và chạy tiếp khi bật lại;
      ở 40× còn khoảng 8 giờ thật từ 2023-09-11. Hết dữ liệu thì nối thêm:
      `python -m simulator.build --extend` (đặt `SIM_END` mới trong `.env`, không xoá dữ liệu cũ).
- [ ] Tunnel console: `ssh -N -L 8010:127.0.0.1:8010 vinlap` → `http://127.0.0.1:8010`.
- [ ] Tunnel Kibana (`5601`) và Airflow; mở sẵn tab: console, Kibana K2, K3, K4, K5, Swagger API
      `http://10.13.31.11:8001/docs`.
- [ ] `scripts/cluster.sh status all`: mọi vai trò `running`; console tab **Máy** → **Kiểm tra tất cả**.
- [ ] Ảnh dự phòng `docs/figures/dashboards/k0.png` … `k8.png` mở sẵn.
- [ ] RAM còn dư trên mỗi máy (`free -m`). Mức đã đo: node1 6,1/8,7 GB; node2 4,5/7,7 GB; node3 4,3/7,7 GB (`free -m`, đủ dịch vụ, không có job batch).

## 1. Kịch bản theo thời gian

| Thời điểm | Phần | Thao tác | Khán giả thấy |
|---|---|---|---|
| 0:00–1:30 | Bài toán + kiến trúc | Slide kiến trúc Lambda | 689,093,408 chuyến; 80% lịch sử (đến 2023-08) ở batch, 20% (từ 2023-09-01) phát lại thành 4 nguồn sống |
| 1:30–3:00 | Console tổng quan | Console → tab **Tổng quan** | Thẻ Kafka (3 broker), ES (3 node, `green`), Silo, Spark (2 worker), Airflow (4 DAG), Pipeline (đồng hồ simulator, độ trễ crawler/stream/forecast), tự làm mới 10 giây |
| | | Tab **Máy** | node1–3 từ `conf/cluster.yaml`, trạng thái từng vai trò |
| 3:00–5:00 | Thu thập → Kafka → stream | Kibana **K4** (crawler & nguồn) | 4 nguồn: REST JSON (Curb), CSV.gz (CMT), SSE XML/JSON (Myle/Helix), HTML (portal); số bản ghi, DLQ, độ trễ crawler |
| | | Kibana **K2** (real-time), refresh 10 s | Số chuyến zone × giờ tăng theo đồng hồ ảo; bản đồ nhu cầu đổi mỗi phút thật |
| 5:00–7:00 | Lambda qua `batch_cutoff` | `curl 10.13.31.11:8001/lambda/state`; Kibana **K5** | `batch_cutoff` hiện tại; alias `zone-demand` = batch (`< cutoff`) + realtime (`≥ cutoff`), không đếm trùng |
| | | Master: `make check-lambda` | Số ô zone–giờ quanh cutoff khớp giữa API và alias |
| 7:00–9:00 | Dự báo + điều xe (A2/A4) + drift (O6) | Kibana **K3**; `curl '10.13.31.11:8001/dispatch/top'` | Dự báo 1–3 giờ tới mỗi zone, Top 10 zone cần điều xe; WAPE dự báo vs thực tế theo giờ (O6). Nêu số offline: WAPE holdout 13,96% (h+1) so với 18,59% của trung bình 4 tuần |
| 9:00–13:00 | Chịu lỗi (M7) | Mục 2 | Hệ thống vẫn chạy khi mất từng thành phần |
| 13:00–14:30 | Chứng minh không mất dữ liệu | Mục 3 | C5 đối soát 0 thiếu / 0 thừa (hoặc giải thích phần lệch), healthcheck xanh |
| 14:30–15:00 | Kết | Slide tổng kết | |

## 2. Chịu lỗi (M7): mỗi lần tắt 1 thành phần

Làm lần lượt, bật lại trước khi tắt cái tiếp theo. Ghi giờ thật mỗi lần tắt/bật để đối soát.

| # | Tắt | Lệnh tắt (máy) | Khán giả thấy | Bật lại | Vì sao không mất dữ liệu |
|---|---|---|---|---|---|
| 1 | 1 broker Kafka | Console tab **Máy** → node2 → Kafka **Tắt** (hoặc `scripts/cluster.sh down node2 kafka`) | Console thẻ Kafka: 2/3 broker, partition thiếu ISR; K2 vẫn cập nhật | node2 → Kafka **Bật** (`scripts/cluster.sh up node2 kafka`) | quorum KRaft tĩnh 3 voter còn 2 (đa số), RF 3, `min.insync.replicas=2`: producer vẫn ghi được, broker bật lại tự bắt kịp ISR |
| 2 | 1 node ES | node3 → Elasticsearch **Tắt** (`scripts/cluster.sh down node3 elasticsearch`) | ES `yellow`, 2 node; Kibana, API, stream, Airflow vẫn trả lời (client ES dùng cả 3 node qua `ES_HOSTS`; console/healthcheck gọi HTTP thô vào node1 nên vẫn tránh tắt ES node1) | node3 → Elasticsearch **Bật** | 1 replica mỗi index (`ES_REPLICAS=1`), replica được promote; về `green` sau khi node quay lại (đã đo: ES chuyển `yellow`, số bản ghi không đổi, API và Kibana vẫn trả 200; về `green` sau 32 s kể từ lệnh bật) |
| 3 | 1 Spark worker | node3 → Spark worker **Tắt** (nên làm khi DAG `lambda_recompute` đang chạy, trigger trên Airflow) | Spark UI: worker `DEAD`, task chạy lại trên worker node2; DAG vẫn xong | node3 → Spark worker **Bật** | Spark tự chạy lại task mất; đã thử trên 2 máy: job vẫn đủ 72 partition, cùng checksum (`docs/DATA_INSIGHTS.md`) |
| 4 | Crawler | node3 → Crawler **Tắt** | Console: độ trễ crawler tăng; K4 đứng; K2 chững lại | node3 → Crawler **Bật** | Crawler lưu vị trí đọc (cursor, file, `Last-Event-ID`) ngoài máy; nguồn giữ dữ liệu: G1 72 giờ ảo, G2 7 ngày ảo, **G3 chỉ 1 giờ ảo** = 1,5 phút thật ở 40× |

**Chú ý crawler:** container `crawler` chạy cả 4 crawler (mỗi nguồn một thread), nên tắt nó là tắt cả 4.
Giữ thời gian tắt **dưới 1,5 phút thật** (giới hạn replay G3 ở `SIM_SPEEDUP=40`); tắt lâu hơn sẽ mất dữ
liệu Myle/Helix thật, đúng như đặc tả nguồn. Muốn chỉ tắt 1 nguồn thì cần chạy crawler với `--only`.

Nút **Tắt/Bật** chạy `deploy.sh down|up <vai-trò>` trên máy qua SSH; log ở tab **Thao tác**. Tắt bằng
`down` xoá container nhưng giữ volume, nên Kafka/ES bật lại giữ dữ liệu. Ghi giờ trong log thao tác để đối soát.

### 2a. Speed layer chịu lỗi: tắt `stream` ~1 giờ ảo rồi bật lại

Chạy trên vinlap (thư mục repo). Ở `SIM_SPEEDUP=40`, 1 giờ ảo = 1,5 phút thật.

```bash
ES=http://10.13.31.11:9200
# 0) mốc trước khi tắt: số chuyến, batch_id cuối của s2_speed, giờ ảo
curl -s "$ES/realtime-trips/_count"
curl -s "$ES/stream-metrics/_search?size=1&sort=batch_id:desc&q=query:s2_speed&filter_path=hits.hits._source"
curl -s http://10.13.31.13:8000/clock

# 1) tắt (hoặc Console → node2 → Stream **Tắt**); crawler vẫn ghi vào Kafka
scripts/cluster.sh down node2 stream
sleep 90        # ~1 giờ ảo
# 2) bật lại; Spark đọc checkpoint s3a://<bucket>/checkpoints/s2_speed_wm và đi tiếp từ offset đã commit
scripts/cluster.sh up node2 stream
scripts/cluster.sh status node2 stream
```

Khán giả thấy: console thẻ Pipeline độ trễ stream tăng trong lúc tắt rồi giảm về mức cũ; `batch_id`
trong `stream-metrics` **tiếp nối** số cũ (không về 0), batch đầu sau khi bật lớn hơn bình thường
(đọc bù phần Kafka tồn trong lúc tắt).

```bash
curl -s "$ES/stream-metrics/_search?size=3&sort=batch_id:desc&q=query:s2_speed&filter_path=hits.hits._source"
```

**Chứng minh không đếm trùng.** Chọn giờ ảo `T0..T1` bao trọn lúc tắt (ví dụ giờ đã đóng ngay trước
và sau). Hai số dưới phải bằng nhau, trước và sau khi tắt/bật:

```bash
T0=2023-09-01T10:00:00-04:00; T1=2023-09-01T12:00:00-04:00
# (a) số chuyến active có pickup trong khoảng (mỗi trip_uid đúng 1 doc)
curl -s -H 'Content-Type: application/json' "$ES/realtime-trips/_count" -d '{"query":{"bool":{"filter":[
  {"term":{"record_status":"active"}},
  {"range":{"pickup_datetime":{"gte":"'$T0'","lt":"'$T1'"}}}]}}}'
# (b) tổng pickups các cửa sổ 1h trong cùng khoảng
curl -s -H 'Content-Type: application/json' "$ES/realtime-zone-demand/_search?size=0&filter_path=aggregations" -d '{
  "query":{"bool":{"filter":[{"term":{"grain":"1h"}},
    {"range":{"window_start":{"gte":"'$T0'","lt":"'$T1'"}}}]}},
  "aggs":{"pickups":{"sum":{"field":"pickups"}},"docs":{"value_count":{"field":"zone_id"}}}}'
# (c) không có cửa sổ trùng: mỗi (grain, zone, window_start) chỉ 1 doc
curl -s -H 'Content-Type: application/json' "$ES/realtime-zone-demand/_search?size=0&filter_path=aggregations" -d '{
  "query":{"range":{"window_start":{"gte":"'$T0'","lt":"'$T1'"}}},
  "aggs":{"dup":{"terms":{"script":"doc[\"grain\"].value+\"-\"+doc[\"zone_id\"].value+\"-\"+doc[\"window_start\"].value","min_doc_count":2,"size":5}}}}'
```

Kỳ vọng: (a) = (b).pickups, (c) rỗng. Vì sao:

- Checkpoint ở S3 lưu offset Kafka và trạng thái watermark/dedup. Micro-batch đang ghi dở lúc tắt sẽ
  được **chạy lại** (at-least-once ở sink), nên sink phải idempotent.
- `realtime-trips`: `_id = trip_uid`, `version = record_version`, `version_type = external_gte`. Ghi
  lại cùng bản → cùng version, `gte` cho phép ghi đè chính nó (không tạo doc mới); bản cũ hơn đến sau
  → 409, bị bỏ qua (`ignore_status=(409,)`). Kết quả: mỗi chuyến đúng 1 doc, luôn bản mới nhất.
- `realtime-zone-demand`: không cộng dồn; mỗi micro-batch **tính lại** cửa sổ bị ảnh hưởng từ
  `realtime-trips` và ghi đè theo `_id = grain-zone-window_start`. Chạy lại bao nhiêu lần cũng ra
  cùng số. Alias `zone-demand` chỉ lấy `grain = 1h` nên tổng trên alias không cộng 5m/1h_slide15m.

### 2b. Phân bố shard ES và leader/ISR Kafka

```bash
# primary (p) / replica (r) của mỗi index nằm trên node khác nhau
curl -s "$ES/_cat/shards/realtime-*,batch-*,lambda-state?v&h=index,shard,prirep,state,node&s=index"
```

Kafka trước và sau khi tắt broker node2 (`scripts/cluster.sh down node2 kafka`):

```bash
ssh -i ~/.ssh/taxi_cluster ubuntu@10.13.31.11 \
  'docker exec nyc-taxi-cluster-kafka-1 /opt/kafka/bin/kafka-topics.sh \
     --bootstrap-server 10.13.31.11:9092 --describe --topic raw.curb.api'
```

Trước: `Leader` rải trên 1/2/3, `Isr: x,y,z` đủ 3. Sau khi tắt node2: partition từng có leader 2
chuyển leader sang 1 hoặc 3, `Isr` còn 2 phần tử (vẫn ≥ `min.insync.replicas=2`, producer ghi
được). Bật lại: `Isr` về 3 (leader không tự trả về 2 cho tới khi preferred leader election chạy).

## 3. Chứng minh không mất dữ liệu

1. Đợi crawler bắt kịp (console: độ trễ crawler về mức trước khi tắt).
2. vinlap: `make reconcile FROM=kafka UNTIL=<giờ ảo hiện tại, ISO>` (C5).
   Kỳ vọng: mỗi nguồn 0 thiếu, 0 thừa so với ground truth; bản ghi hỏng có chủ đích nằm ở DLQ
   (`raw.dlq`). Tham chiếu dev: lượt phát lại 00:00–04:00 ngày 01/09/2023 cho 0 thiếu/0 thừa mỗi nguồn,
   4 chuyến Curb vào DLQ như dự kiến.
3. `venv/bin/python scripts/healthcheck.py`: Kafka ISR đủ, ES `green`, Spark đủ worker, crawler
   `/health`, `lambda-state`.
4. `make check-lambda`: alias và API vẫn khớp quanh `batch_cutoff`.

Kết quả trên cụm: C5 tuần dev 0 thiếu / 0 thừa ở cả 4 nguồn; Kafka đủ ISR lại sau 21 s kể từ lệnh bật;
ES: ES chuyển `yellow`, số bản ghi không đổi, API và Kibana vẫn trả 200; về `green` sau 32 s kể từ lệnh bật.

## 4. Phương án dự phòng

| Sự cố | Xử lý |
|---|---|
| Kibana chậm/không mở | Dùng ảnh `docs/figures/dashboards/k*.png` + `curl` Query API (`/demand`, `/kpi`, `/forecast`, `/dispatch/top`) |
| K2 không tăng | Kiểm console thẻ Pipeline: đồng hồ simulator; `scripts/cluster.sh status node3 simulator` và `status node2 stream` |
| Node không quay lại sau khi bật | `scripts/cluster.sh status <node>`; xem `docker logs` trên VM; bỏ qua bước đó, nói kết quả đã kiểm thử trước |
| ES đỏ (`red`) | Không tắt thêm node; bật lại node vừa tắt rồi đợi `green` |
| Máy OOM | Tắt `forecast`/`alerts` trên máy đó (`scripts/cluster.sh down <node> forecast alerts`), demo tiếp phần còn lại |
| Mất mạng tới cụm | Chiếu video quay buổi tổng duyệt (quay ở buổi tổng duyệt, ghi đường dẫn vào đây) |

Tổng duyệt trước ngày demo ít nhất 1 lần, ghi lại số đo vào `docs/REPORT.md` mục 10.
