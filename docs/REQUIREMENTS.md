# Requirements: NYC Taxi Lambda Architecture

Tài liệu mô tả các feature cần làm cho final project, dựa trên:

- Đề bài `Projects-20261B.pdf` (Final Project, môn Big Data).
- Kết quả khảo sát dữ liệu yellow taxi 2016-01 → 2026-09 đã tải về `dataset/parquet/` (mục 2).

Mục tiêu chính của tài liệu: chỉ ra **chuỗi việc tuần tự (critical path)** cần làm nhanh nhất, và những
việc **chạy song song** được để chia người.

---

## 1. Yêu cầu từ đề bài

| Mã | Yêu cầu đề bài | Cách đáp ứng trong project |
|---|---|---|
| P1 | Kiến trúc Lambda: data collection → batch layer + speed layer → serving layer → query → analytics, có *decision making feedback loop* | Nguồn giả lập → crawler → Kafka → (Spark batch trên MinIO) + (Spark Structured Streaming) → Elasticsearch → Spark SQL / Kibana → Spark MLlib; vòng phản hồi bằng dự báo nhu cầu đưa lên dashboard điều phối |
| P2 | Dữ liệu thoả mãn tối thiểu 3V | **Volume**: 689 triệu chuyến, 9.7 GB parquet (80% lưu trữ lịch sử). **Velocity**: 20% mới nhất phát ra liên tục từ các nguồn giả lập theo đồng hồ ảo, crawler kéo về không ngừng. **Variety**: 4 nguồn, mỗi nguồn một giao thức và một cấu trúc (REST JSON lồng nhau, file CSV, push stream XML/JSON lines, trang HTML), có trường rác, đổi schema giữa chừng, cộng parquet lịch sử, zone CSV + shapefile, thời tiết/ngày lễ |
| P3 | Dashboard trực quan giúp hiểu tổng quan dữ liệu | Kibana: dashboard tổng quan (batch), dashboard real-time, dashboard crawler/nguồn, dashboard ML |
| P4 | Phân tích: tối thiểu thống kê, khuyến khích ML/AI, giải quyết bài toán thực tế | Thống kê xu hướng (2.1), phát hiện bất thường real-time (2.2), dự báo nhu cầu (2.3), phát hiện chuyến đi gian lận (2.4) |
| P5 | Công nghệ gợi ý: Kafka; GG bucket / Elasticsearch / MongoDB; Spark; Kibana | Kafka, MinIO (S3-compatible, đóng vai bucket/HDFS), Elasticsearch, Spark, Kibana |

**Bài toán thực tế chọn làm trọng tâm**: *Hỗ trợ điều phối taxi*: biết nhu cầu đang ở đâu (real-time),
sẽ ở đâu (dự báo), và chuyến nào bất thường (gian lận/lỗi đồng hồ).

---

## 2. Hiện trạng dữ liệu (ràng buộc thiết kế)

Nguồn: NYC TLC trip record data, chỉ **yellow taxi**, `2016-01` → `2026-09` (129 file, mỗi tháng 1 file).

| Thuộc tính | Giá trị |
|---|---|
| Số chuyến | 689,093,408 (2016: 131M → 2020: 24.6M → 2025: 48.7M) |
| Dung lượng | 9.7 GB parquet; nén GZIP (2016-01 → 2023-01), ZSTD (2023-02 →) |
| Số cột | **không đồng nhất**: 19 cột (108 file), 20 cột từ 2025-01 (`cbd_congestion_fee`), 21 cột từ 2026-06 (`request_source`) |
| Phiên bản schema | **16** (tính cả kiểu dữ liệu): `passenger_count`, `RatecodeID` đổi int64 ↔ double; `VendorID`, `PULocationID`, `DOLocationID` int64 → int32 (2023-02); `congestion_surcharge` (2016–2018) và `airport_fee` (đến 2020-10) có kiểu `null` khi rỗng cả tháng |
| Đổi tên cột | `airport_fee` → `Airport_fee` từ 2023-02 |

Chất lượng dữ liệu (quét toàn bộ 689M dòng):

| Vấn đề | Số dòng | Tỷ lệ |
|---|---|---|
| Nhóm thiếu dữ liệu đồng hồ: `payment_type = 0` **và** null `passenger_count`, `RatecodeID`, `store_and_fwd_flag` | 30,079,375 | 4.37% |
| `trip_distance <= 0` | 8,340,359 | 1.21% |
| Zone 264/265 (unknown / ngoài NYC) | 10,943,630 | 1.59% |
| `fare_amount < 0` | 4,967,499 | 0.72% |
| `total_amount < 0` | 2,974,107 | 0.43% |
| `passenger_count = 0` | 5,941,384 | 0.86% |
| Thời lượng = 0 | 1,462,026 | 0.21% |
| Dropoff trước pickup | 83,447 | 0.01% |
| Pickup nằm ngoài tháng của file | 19,520 | ~0% |
| Giá trị cực đoan | pickup năm 2001 và 2098, `trip_distance` 19 triệu dặm, `fare_amount` −133 triệu | |

Mã chưa có trong code hiện tại: `payment_type = 0` (Flex Fare), `VendorID` 3/4/5 (không có trong data
dictionary), 6 (Myle), 7 (Helix); `request_source` (HV0003, HV0005, A, CC, EH…) chưa có tài liệu.

### 2.1 Chia dữ liệu: 80% lịch sử, 20% giả lập

Chia theo thời gian, mốc `SIM_START = 2023-09-01` (theo số chuyến, gần đúng 80/20):

| Phần | Khoảng thời gian | Số chuyến | Tỷ lệ | Vai trò |
|---|---|---|---|---|
| **Lịch sử** | 2016-01 → 2023-08 (92 file) | 552,536,398 | 80.18% | Đã lưu trữ và xử lý sẵn: nạp thẳng vào batch layer (bronze → silver → gold) |
| **Giả lập** | 2023-09 → 2026-09 (37 file) | 136,557,010 | 19.82% | **Không** nạp trực tiếp. Biến thành các nguồn dữ liệu "sống" (mục 3.2); crawler kéo về liên tục |

Phân bố hãng trong phần giả lập (dùng để chia nguồn):

| VendorID | Hãng | Số chuyến | Tỷ lệ |
|---|---|---|---|
| 2 | Curb Mobility | 106,714,625 | 78.15% |
| 1 | Creative Mobile Technologies (CMT) | 28,798,337 | 21.09% |
| 7 | Helix | 951,144 | 0.70% |
| 6 | Myle Technologies | 92,904 | 0.07% |

Bình quân 3.69 triệu chuyến/tháng ≈ **5,056 chuyến / giờ dữ liệu**.

**Hệ quả bắt buộc**:

1. Không đọc gộp cả thư mục bằng `mergeSchema`: phải đọc **từng file** rồi ép về một schema chuẩn (R1).
2. Quy tắc làm sạch phải là **một module dùng chung** cho batch và streaming, để hai layer cho cùng kết
   quả (R1, B1, S2).
3. Không xoá dữ liệu bẩn: gắn cờ chất lượng (`dq_flags`), để thống kê và phát hiện gian lận dùng được.
4. Dữ liệu giả lập phải **truy ngược được về bản gốc** (mỗi chuyến có `trip_uid` ổn định) để kiểm chứng
   crawler không mất/không trùng dữ liệu (C5).

---

## 3. Kiến trúc mục tiêu

```mermaid
flowchart LR
    subgraph HIST[Lịch sử 80%]
        TLC80[(TLC parquet<br/>2016-01 → 2023-08)]
    end
    subgraph SIM[Nguồn giả lập 20%: 2023-09 → 2026-09]
        CLOCK{{Đồng hồ ảo}}
        G1[G1 Curb REST API<br/>JSON lồng nhau]
        G2[G2 CMT file drop<br/>CSV.gz]
        G3[G3 Myle/Helix push<br/>SSE: XML + JSON lines]
        G4[G4 TLC portal<br/>HTML]
    end
    subgraph COL[Data collecting]
        C1[Crawler REST] & C2[Crawler file] & C3[Crawler push] & C4[Scraper HTML] --> KAFKA[[Kafka<br/>raw.* topics]]
    end
    subgraph BATCH[Batch layer]
        BRONZE[(MinIO bronze<br/>parquet lịch sử + raw crawl)] --> SILVER[(MinIO silver<br/>trips_clean)] --> GOLD[(MinIO gold<br/>batch views)]
    end
    subgraph SPEED[Speed layer]
        SSS[Spark Structured Streaming<br/>adapter theo nguồn + clean + window agg + anomaly]
    end
    subgraph SERVE[Serving layer]
        ES[(Elasticsearch<br/>batch-* + realtime-* + ml-* + crawler-*)]
    end
    subgraph ANA[Query & analytics]
        SQL[Spark SQL / notebooks]
        ML[Spark MLlib<br/>forecast + fraud]
        KIB[Kibana dashboards]
    end
    EXT[(Thời tiết / ngày lễ<br/>Zone CSV + shapefile)]
    CLOCK --> G1 & G2 & G3 & G4
    G1 --> C1
    G2 --> C2
    G3 --> C3
    G4 --> C4
    TLC80 --> BRONZE
    KAFKA --> SSS
    KAFKA -->|archive raw| BRONZE
    EXT --> SILVER
    GOLD --> ES
    SSS --> ES
    SILVER --> SQL
    ORCH{{Apache Airflow<br/>batch recompute + cutoff}} -.->|lịch chạy| BATCH
    ORCH -.->|đổi alias + dọn real-time| ES
    ES --> API[Query API<br/>ghép batch + real-time]
    ML -.->|sai số cao → retrain| ORCH
    GOLD --> ML --> ES
    ES --> KIB
    KIB -.->|decision feedback:<br/>điều phối theo dự báo| ML
```

Quyết định thiết kế:

| Chủ đề | Quyết định |
|---|---|
| Lưu trữ batch | MinIO (S3A) theo 3 tầng `bronze/` (raw), `silver/` (trips_clean, partition `year/month`), `gold/` (batch views). MinIO thay HDFS trong sơ đồ đề bài, tương ứng "GG bucket" |
| Batch layer | Nạp sẵn 80% lịch sử. Mỗi lần *batch recompute* gộp thêm dữ liệu crawl đã archive vào bronze → silver/gold bao phủ tới thời điểm hiện tại (đúng tinh thần Lambda: batch tính lại toàn bộ, speed chỉ bù phần chưa được batch xử lý) |
| Speed layer | Chỉ nhận dữ liệu do crawler đưa về Kafka; không đọc parquet |
| Velocity | Đồng hồ ảo `SIM_START=2023-09-01`, `SIM_SPEEDUP` (mặc định 60: 1 giờ dữ liệu = 1 phút thật, ≈ 84 chuyến/giây tổng). Nguồn chỉ "công bố" bản ghi có `available_at ≤ giờ ảo hiện tại` |
| Event time | `tpep_pickup_datetime` là event time; `available_at` (thời điểm nguồn công bố) tạo độ trễ thực tế; streaming có watermark cho dữ liệu đến muộn |
| Kafka | Mỗi nguồn một topic raw (`raw.curb.api`, `raw.cmt.files`, `raw.mh.push`, `raw.portal.html`) chứa **payload nguyên bản** bọc trong envelope chung; chuẩn hoá ở speed layer bằng adapter theo nguồn |
| Master dataset | `bronze/` **bất biến, chỉ ghi thêm**: không sửa/xoá; bản sửa đi vào như phiên bản mới. Batch layer luôn tính lại được toàn bộ từ bronze (O1) |
| Batch recompute | **Apache Airflow** chạy DAG định kỳ theo giờ ảo (mặc định mỗi ngày ảo): B1 → B3 → B4 → đánh giá ML; mỗi lần chạy có `run_id` và `batch_cutoff` (O2) |
| Serving | Elasticsearch: index `batch-*`, `realtime-*`, `ml-*`, `crawler-*`. Batch view ghi vào index mới mỗi lần chạy rồi đổi alias nguyên khối (O3). Alias hợp nhất có **filter theo `batch_cutoff`**: batch phủ `< cutoff`, real-time phủ `≥ cutoff`, không đếm trùng (O4) |
| Query | Query API ghép batch + real-time theo cutoff; Spark SQL cho truy vấn ad-hoc (O5, V2) |

### 3.1 Hai môi trường: dev trên 1 máy, triển khai cuối trên nhiều máy

Mọi feature (trừ nhóm M) phải **phát triển và chạy được trọn vẹn trên 1 máy** của từng thành viên. Chỉ
giai đoạn cuối mới dựng cụm nhiều máy. Code không được biết mình đang chạy ở đâu: mọi endpoint lấy từ
`.env`, nên chuyển môi trường = đổi `.env` + compose file, **không sửa code**.

| Thành phần | Dev (1 máy, mỗi người tự chạy) | Triển khai cuối (nhiều máy) |
|---|---|---|
| Spark | `SPARK_MASTER=local[*]` (pyspark trong venv), không cần cluster | Spark standalone: 1 master + worker trên mỗi máy |
| MinIO | 1 container | MinIO distributed (≥ 2 node, erasure coding) |
| Kafka | 1 broker KRaft, replication factor 1 | 3 broker, replication factor 3 (`min.insync.replicas=2`) |
| Elasticsearch | single-node, heap 1 GB | cluster ≥ 2 node, 1 replica cho mỗi index |
| Kibana | 1 container | 1 container trỏ tới cluster ES |
| Airflow | `airflow standalone` (LocalExecutor + PostgreSQL), 1 container + 1 Postgres | Scheduler + webserver + PostgreSQL trên máy điều phối; task `spark-submit` lên Spark standalone |
| Simulator (G) | 1 container chạy cả 4 nguồn | Chạy trên 1 máy riêng (giống "bên ngoài" hệ thống) |
| Crawler (C) | 1 container / process | Mỗi crawler 1 container, có thể nằm trên máy khác nhau |
| Dữ liệu | **mẫu**: lịch sử 3 tháng (2023-06 → 2023-08); giả lập 1 tuần (2023-09-01 → 2023-09-07) | đủ 80% lịch sử + 20% giả lập |
| Compose | `docker/compose.dev.yaml` (một lệnh `up`) | `docker/compose.cluster.node<N>.yaml` theo vai trò từng máy |
| RAM tối thiểu | ~14–16 GB (ES 1 GB, Kafka 0.5 GB, Airflow + Postgres ~2 GB, MinIO, Kibana, simulator, Spark driver 4 GB). Máy yếu bật Airflow qua compose profile `orchestration` chỉ khi cần | theo cấu hình cluster |

Quy tắc để dev 1 máy không "gãy" khi lên nhiều máy:

- Không hard-code `localhost`, IP, số partition, số replica: tất cả qua `.env` / tham số.
- Topic Kafka và index ES tạo bằng script (`scripts/init_kafka.sh`, `scripts/init_es.py`) đọc số
  partition/replica từ `.env`.
- Checkpoint streaming, trạng thái crawler và dữ liệu luôn nằm trên MinIO/Kafka, không ghi đĩa local.
- Spark job không dùng `collect()`/`toPandas()` trên dữ liệu lớn, không giả định chạy trên driver.

### 3.2 Nguồn giả lập và crawler

Tất cả nguồn **được dựng từ dữ liệu 20% mình có** (không bịa chuyến đi), nhưng mỗi nguồn đóng gói dữ liệu
theo cách riêng và **thêm trường rác + sự cố** để crawler phải xử lý như với hệ thống thật.

| Nguồn | Dữ liệu gốc | Giao thức | Cấu trúc | Nhịp công bố |
|---|---|---|---|---|
| **G1 Curb REST API** | Chuyến VendorID 2 (78%) | HTTP REST, API key, phân trang cursor | JSON lồng nhau (`pickup.location.zone_id`…), tiền theo **cent**, thời gian ISO-8601 có offset `-04:00/-05:00` | Liên tục; mỗi chuyến xuất hiện sau khi trả khách 0–5 phút ảo |
| **G2 CMT file drop** | Chuyến VendorID 1 (21%) | Thư mục HTTP listing (hoặc bucket MinIO `vendor-drop`) | CSV gzip, header riêng (`PickupTime`, `PU_Zone`…), quãng đường theo **km**, ngày giờ kiểu `MM/DD/YYYY hh:mm AM` | Mỗi 15 phút ảo 1 file; thỉnh thoảng file nộp lại (bản sửa) |
| **G3 Myle/Helix push** | Chuyến VendorID 6 + 7 (0.77%) | Server-Sent Events (kết nối dài, có `Last-Event-ID`) | Trộn 2 định dạng: Myle gửi **XML**, Helix gửi **JSON lines**; xen kẽ event không phải chuyến đi | Đẩy ngay khi chuyến hoàn tất |
| **G4 TLC public portal** | Tổng hợp **tất cả** chuyến giả lập theo zone × giờ + bảng "chuyến gần đây" | Trang HTML nhiều trang, có phân trang | HTML với bảng, script, quảng cáo, menu; giá trị có định dạng hiển thị (`$1,234.50`, `1.2k`) | Cập nhật mỗi giờ ảo |
| G5 *(mở rộng)* GPS telemetry | Nội suy toạ độ giữa tâm zone đón và trả (từ shapefile) | SSE / WebSocket | JSON điểm toạ độ tần suất cao | Mỗi 30 giây ảo/xe |
| G6 *(mở rộng)* Phản hồi khách | Sinh từ chuyến có `dq_flags` (giá bất thường, tip âm…) theo template | REST | **Văn bản tự do** (đa ngôn ngữ, emoji, HTML entity) | Ngẫu nhiên |

**Trường rác & sự cố bắt buộc** (cấu hình tỷ lệ, seed cố định để tái lập):

| Loại | Ví dụ | Nguồn |
|---|---|---|
| Metadata / tracking | `request_id`, `trace_id`, `session_token`, `_links`, `server_host`, `latency_ms`, `api_version` | G1, G3 |
| Quảng cáo / khuyến mãi / A-B test | khối `promotions[]`, `experiment_flags{}`, banner HTML, `<script>` tracking | G1, G4 |
| Trường cũ / vô nghĩa | `fare_amt_legacy`, `reserved_1..3`, cột trống, cột `internal_code` | G1, G2 |
| Kiểu không nhất quán | số dạng chuỗi (`"12.50"`), `"N/A"`, `""`, `null`, boolean `"Y"/"true"/1` | tất cả |
| Đơn vị / định dạng khác nhau | cent vs dollar, km vs mile, epoch ms vs ISO vs `MM/DD/YYYY`, múi giờ | G1, G2, G3 |
| Trùng lặp | ~1% bản ghi lặp lại (giữa các trang, file nộp lại, retry push) | G1, G2, G3 |
| Đến muộn / sai thứ tự | ~2% bản ghi công bố trễ vài giờ ảo; thứ tự không theo thời gian | G1, G3 |
| Hỏng | ~0.1% JSON/XML lỗi cú pháp, dòng CSV thiếu cột, ký tự BOM, encoding latin-1 | tất cả |
| Sự cố giao thức | HTTP 429 + `Retry-After`, 5xx ngẫu nhiên, timeout, mất kết nối SSE, file `.tmp` đang ghi dở | G1–G4 |
| **Đổi schema giữa chừng** | G1 lên `v3` từ `2025-01-05` (thêm `cbd_congestion_fee`, đổi tên vài trường); G4 đổi layout HTML (class CSS) ở một mốc thời gian | G1, G4 |
| Event không liên quan | `heartbeat`, `driver_status`, `system_notice` | G3 |
| **Sửa / huỷ sau khi công bố** | ~3% chuyến có bản sửa (giá, tip, phụ phí, `dropoff`) công bố sau 1–48 giờ ảo; ~0.5% bị huỷ (`status=voided`); mỗi lần sửa tăng `version` và `updated_at` | G1, G2 (file nộp lại) |
| **Giới hạn thời gian lưu** | G1 chỉ trả dữ liệu `available_at` trong 72 giờ ảo gần nhất; G2 xoá file cũ hơn 7 ngày ảo; G3 chỉ replay được 1 giờ ảo theo `Last-Event-ID`. Crawler chết lâu hơn mức này là **mất dữ liệu thật** | G1, G2, G3 |
| **Xác thực hết hạn** | G1 cấp access token (OAuth2 client credentials) sống 15 phút thật, trả 401 khi hết hạn; client secret đổi theo lịch (cho phép 2 secret song song trong thời gian chuyển giao) | G1 |

Mỗi nguồn sinh kèm **đáp án (ground truth manifest)**: số chuyến thật theo giờ ảo, danh sách `trip_uid`
bị nhân bản/làm hỏng có chủ đích, và **phiên bản cuối cùng** (`version`, `status`) của mỗi chuyến, để C5
đối soát.

---

## 4. Danh sách feature

Ký hiệu cỡ việc: **S** ≤ 1 ngày, **M** 2–3 ngày, **L** 4–6 ngày (một người). **CP** = nằm trên critical path.

### 4.0 Nền tảng

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| R1 | **Canonical schema + module làm sạch dùng chung** | — | M | ✅ |
| R2 | Dev stack 1 máy: `docker/compose.dev.yaml` (MinIO, Kafka, Elasticsearch, Kibana, Airflow) + `.env.dev` | — | M | ✅ |
| R3 | Nạp **80% lịch sử** (2016-01 → 2023-08) vào MinIO bronze | dữ liệu đã tải | S | |
| R4 | CI: GitHub Actions chạy `ruff` + `pytest`, đặt làm required check của `main` | — | S | |
| R5 | Bộ dữ liệu mẫu dùng chung cho dev | R1 (interface) | S | ✅ |

**R1: Canonical schema + module làm sạch** (`src/taxi/schema.py`, `src/taxi/cleaning.py`)
- Schema `trips_clean` cố định: tên cột snake_case, kiểu cố định (`vendor_id int`, `passenger_count int`,
  `ratecode_id int`, tiền `double`, thời gian `timestamp`), gộp `airport_fee`/`Airport_fee`, giữ
  `cbd_congestion_fee` và `request_source` (null khi không có); thêm `trip_uid`, `source`, `ingested_at`,
  `record_version` (1 cho dữ liệu lịch sử), `record_status` (`active`/`voided`), `updated_at`.
- Hàm đọc **một file** parquet bất kỳ trong 16 phiên bản schema và trả về đúng schema chuẩn.
- Bảng mã: `payment_type` 0–6, `VendorID` 1–7 (3/4/5 = `UNDOCUMENTED_<n>`), `RatecodeID` 1–6, 99.
- Cột suy diễn: `trip_duration_min`, `pickup_date`, `pickup_hour`, `day_of_week`, `year`, `month`,
  `avg_speed_mph`.
- `dq_flags` theo bảng chất lượng mục 2: `missing_meter_data`, `non_positive_distance`, `negative_amount`,
  `zero_passengers`, `unknown_zone`, `bad_duration`, `out_of_period`, `outlier_value`. Cột `is_valid` =
  không có cờ nào trong nhóm "loại khỏi thống kê".
- **Hàm thuần trên DataFrame**, dùng được cho batch (`spark.read`) lẫn streaming (`readStream`).
- Tiêu chí xong: unit test cho từng phiên bản schema và từng cờ.

**R2: Dev stack 1 máy**
- `docker/compose.dev.yaml`: MinIO, Kafka (KRaft, 1 broker), Elasticsearch (single-node, heap 1 GB),
  Kibana, Airflow + PostgreSQL (profile `orchestration`); Spark chạy `local[*]` trong venv. Cấu hình qua `.env.dev` (copy thành `.env`).
- Script khởi tạo: bucket MinIO, topic Kafka, index template ES (đọc partition/replica từ `.env`).
- Tiêu chí xong: trên máy ~16 GB RAM, một lệnh `docker compose ... up` lên đủ dịch vụ; một Spark job
  `local[*]` đọc/ghi được MinIO; Kibana mở được.

**R5: Dữ liệu mẫu**: script tạo `dataset/sample/`: lịch sử 3 tháng (2023-06 → 2023-08), giả lập 1 tuần
(2023-09-01 → 2023-09-07), cộng 1 file đại diện cho mỗi phiên bản schema (test R1).

### 4.1 Nguồn giả lập (simulator)

Một service (`src/simulator/`, FastAPI + background writer), chạy như một "thế giới bên ngoài" độc lập
với hệ thống.

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| G0 | **Lõi simulator**: `trip_uid`, đồng hồ ảo, thư viện chèn rác/sự cố, materialize dữ liệu nguồn, ground truth | R1 (interface), R5 | M | ✅ |
| G1 | Curb REST API (JSON, cursor, OAuth2 token, 429/5xx, v2 → v3, `updated_since`, truy vấn theo khoảng thời gian) | G0 | M | ✅ |
| G2 | CMT file drop (CSV.gz mỗi 15 phút ảo, nộp lại, file `.tmp`) | G0 | M | |
| G3 | Myle/Helix push (SSE, XML + JSON lines, heartbeat, `Last-Event-ID`) | G0 | M | |
| G4 | TLC public portal (HTML, phân trang, quảng cáo, đổi layout) | G0 | M | |
| G5 | *(mở rộng)* GPS telemetry | G0, X2 | M | |
| G6 | *(mở rộng)* Phản hồi khách dạng văn bản | G0 | S | |

**G0: Lõi simulator**
- `trip_uid` ổn định = hash(file tháng, vị trí dòng); không đổi giữa các lần build.
- `available_at` = dropoff + độ trễ theo nguồn + jitter; ~2% trễ nhiều giờ.
- Đồng hồ ảo dùng chung (`SIM_START`, `SIM_SPEEDUP`, `SIM_END`), có API `GET /clock` và cho phép bắt
  đầu ở bất kỳ mốc nào trong giai đoạn giả lập (demo không cần chạy lại từ đầu).
- Materialize một lần: 37 file parquet → kho dữ liệu riêng cho từng nguồn, sắp theo `available_at`,
  partition theo giờ ảo (để server đọc nhanh, không quét lại parquet gốc).
- Thư viện chèn rác/sự cố (mục 3.2) cấu hình theo `simulator.yaml`, seed cố định.
- Sinh **luồng sửa/huỷ**: với mỗi chuyến được chọn, tạo thêm các bản `version` 2, 3… có `updated_at`
  riêng; bản sửa được công bố theo `updated_at` như một bản ghi mới.
- Áp **giới hạn thời gian lưu** cho từng nguồn (mục 3.2): dữ liệu quá hạn không còn lấy được.
- Ground truth manifest theo giờ ảo × nguồn.
- Tiêu chí xong: build lại 2 lần ra kết quả giống hệt; tổng số chuyến các nguồn = 136,557,010.

**G1–G4**: mỗi nguồn có tài liệu spec + **file payload mẫu** (`docs/contracts/sources/<nguồn>.md`,
`tests/fixtures/sources/<nguồn>/`) commit **trước khi cài đặt**, để người viết crawler và adapter làm
song song. Tiêu chí xong: chạy liên tục ≥ 1 giờ thật không lỗi; dữ liệu công bố khớp ground truth.

### 4.2 Crawler (data collection)

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| C0 | **Khung crawler dùng chung**: envelope, checkpoint, retry/backoff, rate limit, dedupe sơ bộ, metrics, ghi Kafka | R2 | M | ✅ |
| C1 | Crawler REST cho G1 (poll + cursor, xử lý 429/5xx, đổi version API) | C0, spec G1 | M | ✅ |
| C2 | Crawler file cho G2 (theo dõi listing, tải file mới, bỏ `.tmp`, xử lý file nộp lại) | C0, spec G2 | S | |
| C3 | Crawler push cho G3 (kết nối SSE dài, reconnect với `Last-Event-ID`, lọc heartbeat) | C0, spec G3 | S | |
| C4 | Scraper HTML cho G4 (phân trang, parse bảng, chịu được đổi layout) | C0, spec G4 | M | |
| C5 | Đối soát: dữ liệu đã crawl + chuẩn hoá so với ground truth (thiếu/trùng/hỏng/sai phiên bản theo giờ ảo × nguồn) | S1, G0 | M | |
| C6 | **Backfill / catch-up**: phát hiện khoảng trống, kéo bù song song theo khoảng thời gian trước khi nguồn hết hạn lưu | C0, C1–C3 | M | |
| C7 | **Thu thập bản sửa/huỷ** (incremental theo `updated_since` / file nộp lại) và upsert theo `trip_uid` + `version` | C1, C2, G0 (luồng sửa) | M | |
| C8 | **Phát hiện đổi schema lúc crawl**: kiểm payload theo contract nguồn, gắn cờ + cảnh báo khi lệch | C0, spec G1–G4 | S | |
| C9 | **Exactly-once vào Kafka**: idempotent producer + transaction ghi payload và checkpoint cùng lúc | C0 | M | |
| C10 | **Xác thực**: lấy/làm mới token, xoay vòng secret, không lộ secret trong log/envelope | C0, G1 | S | |

**C0**: mọi crawler ghi **payload nguyên bản** lên Kafka trong envelope chung
`{source, crawler_id, crawled_at, request{url, status, headers}, content_type, payload}`; trạng thái
(cursor, file đã tải, `Last-Event-ID`) lưu bền (MinIO hoặc Kafka compacted topic), restart không mất/trùng;
xuất metrics (số request, lỗi, độ trễ so với giờ ảo) vào ES `crawler-metrics`.
Tiêu chí xong: tắt/bật crawler giữa chừng, C5 vẫn báo 0 bản ghi mất.

**C6: Backfill / catch-up**
- Metric `crawl_lag` = giờ ảo hiện tại − `available_at` mới nhất đã crawl, theo từng nguồn.
- Khi khởi động hoặc khi phát hiện khoảng trống (so checkpoint với giờ ảo, hoặc C5 báo thiếu), crawler mở
  **luồng catch-up** riêng: G1 truy vấn theo khoảng `from/to`, G2 duyệt lại listing, G3 reconnect với
  `Last-Event-ID` cũ; luồng real-time vẫn chạy song song, không bị chặn.
- Ưu tiên khoảng sắp hết hạn lưu trước; nếu đã quá hạn thì ghi nhận **mất dữ liệu có chủ đích**
  (`crawler-gaps`) thay vì im lặng.
- Tiêu chí xong: tắt crawler 24 giờ ảo rồi bật lại → C5 báo 0 bản ghi mất; tắt quá hạn lưu → khoảng mất
  được báo đúng trên K4.

**C7: Bản sửa/huỷ**
- C1 poll thêm endpoint `?updated_since=<checkpoint>`; C2 nhận diện file nộp lại (cùng tên, khác
  checksum/`revision`) và chỉ gửi các dòng thay đổi.
- Envelope mang `record_version`; S1 map thành `record_version`, `record_status`, `updated_at` (R1).
- Speed layer (S2) giữ phiên bản mới nhất trong watermark; bản sửa đến **sau** watermark do batch
  recompute (B1) xử lý: B1 khử trùng theo `trip_uid` giữ `record_version` lớn nhất, bỏ chuyến `voided`
  khỏi thống kê. Đây là minh hoạ trực tiếp vai trò "batch sửa sai cho speed" của Lambda.
- Tiêu chí xong: sau khi B1 chạy lại, mọi chuyến trong silver có đúng phiên bản cuối theo ground truth.

**C8: Phát hiện đổi schema**: mỗi nguồn có contract máy đọc được (JSON Schema cho G1/G3-JSON, XSD hoặc
danh sách thẻ cho G3-XML, danh sách cột cho G2, selector bắt buộc cho G4) trong `docs/contracts/sources/`.
Payload lệch contract **vẫn được ghi raw** nhưng envelope có `schema_status=drift` + mô tả khác biệt; ghi sự
kiện vào ES `crawler-schema-events` và hiện cảnh báo trên K4. Tiêu chí: G1 lên v3 và G4 đổi layout đều
được phát hiện trong ≤ 1 giờ ảo.

**C9: Exactly-once**: Kafka producer `enable.idempotence=true` + `transactional.id` theo crawler; mỗi lô
ghi payload vào `raw.*` và checkpoint vào topic compacted `crawler.state` trong **cùng một transaction**;
consumer (S2, S4) đọc `isolation.level=read_committed`. Tiêu chí: kill -9 crawler ngẫu nhiên 20 lần trong
1 giờ thật → C5 báo 0 mất, 0 trùng do crawler (trùng do nguồn vẫn còn, adapter xử lý).

**C10: Xác thực**: client credentials lấy từ `.env`/Docker secret, không bao giờ commit; tự làm mới token
trước khi hết hạn và khi gặp 401 (retry đúng một lần); hỗ trợ hai secret song song khi xoay vòng; header
`Authorization` bị che trong envelope và log.

### 4.3 Batch layer

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| B1 | Job bronze → silver (`trips_clean`): parquet lịch sử **+ raw crawl đã archive** | R1, R3, S1 | M | ✅ |
| B2 | Báo cáo chất lượng dữ liệu (DQ report), tách theo nguồn | B1 | S | |
| B3 | Job silver → gold (batch views) | B1 | M | ✅ |
| B4 | Đẩy batch views lên Elasticsearch | B3, R2 | S | ✅ |
| B5 | Enrichment: join zone + thời tiết + ngày lễ | B1, X1 | S | |

**B1**: (a) đọc từng file parquet lịch sử bằng R1; (b) đọc raw crawl đã archive (S4) qua **adapter S1** rồi
R1; ghi `silver/trips_clean` partition `year/month`, idempotent, khử trùng theo `trip_uid` giữ
`record_version` lớn nhất (C7). Phần (a) làm
trước, không cần chờ S1; phần (b) ghép vào khi S1 xong. Tiêu chí: số dòng silver lịch sử = bronze; phần
crawl khớp ground truth sau khử trùng.

**B3: Batch views** (`gold/`), là nguồn cho dashboard và ML:

| View | Grain | Chỉ số |
|---|---|---|
| `zone_hourly_demand` | zone × giờ | số chuyến pickup/dropoff, doanh thu, quãng đường, thời lượng TB |
| `od_daily` | cặp zone đón–trả × ngày | số chuyến, giá TB |
| `daily_kpi` | ngày | chuyến, doanh thu, tip %, tỷ lệ thanh toán thẻ, tốc độ TB |
| `monthly_trend` | tháng | KPI theo tháng 2016 → nay (COVID, phí congestion 2019, CBD 2025) |
| `zone_hour_baseline` | zone × day_of_week × hour | mean/stddev số chuyến: baseline cho phát hiện bất thường (S3) |
| `dq_monthly` | tháng × nguồn × loại cờ | số dòng bị gắn cờ |

**B4**: ghi các view vào ES, index `batch-<view>`.

### 4.4 Speed layer

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| S1 | **Adapter theo nguồn**: raw payload (JSON/CSV/XML/HTML) → schema R1; dùng chung cho stream và batch | R1, spec G1–G4 | M | ✅ |
| S2 | Streaming job: Kafka `raw.*` → adapter → clean → window aggregate → ES | S1, C1 | L | ✅ |
| S3 | Phát hiện bất thường real-time | S2, B3 (`zone_hour_baseline`) | M | |
| S4 | Archive raw crawl từ Kafka vào bronze | C0 | S | |

**S1** (`src/taxi/adapters/<nguồn>.py`): bỏ trường rác, quy đổi đơn vị (cent → dollar, km → mile), chuẩn
hoá thời gian về giờ New York, map tên trường theo từng version API, bỏ event không phải chuyến đi, đưa bản
ghi hỏng vào dead-letter (`raw.dlq`) kèm lý do. Kiểm thử bằng fixtures của G1–G4, chưa cần simulator chạy.

**S2**: `readStream` các topic `raw.*` → S1 → R1 → khử trùng theo `trip_uid` (có watermark) → aggregate
cửa sổ 5 phút (tumbling) và 1 giờ (sliding 15 phút) theo zone → ghi ES `realtime-zone-demand` (upsert theo
`zone + window`), checkpoint trên MinIO. Tiêu chí: độ trễ từ lúc nguồn công bố tới ES < 30 giây thật ở
`SIM_SPEEDUP` mặc định; kết quả một cửa sổ khớp với batch khi B1 xử lý lại cùng dữ liệu.

**S3**: so sánh cửa sổ hiện tại với baseline zone × thứ × giờ (z-score) → `realtime-alerts`; kèm cảnh báo
chuyến bất thường theo luật.

### 4.5 Serving & query

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| V1 | Thiết kế index ES + alias hợp nhất batch/real-time | B4, S2 | S | ✅ |
| V2 | Spark SQL / notebook truy vấn ad-hoc trên silver/gold | B1 | S | |

**V1**: mapping cố định, alias `zone-demand` trỏ cả `batch-zone_hourly_demand` lẫn `realtime-zone-demand`;
batch phủ tới mốc lần recompute gần nhất, real-time phủ phần sau mốc đó. Cơ chế cụ thể ở O3/O4.

### 4.5.1 Điều phối Lambda (orchestration)

Phần làm cho batch layer và speed layer **phối hợp đúng kiểu Lambda**: batch tính lại định kỳ, speed chỉ
bù phần sau mốc batch, truy vấn không trùng/không hụt, mô hình được cập nhật theo dữ liệu mới.

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| O1 | Master dataset bất biến (bronze append-only + kiểm tra) | R3, S4 | S | |
| O2 | **Airflow DAG batch recompute** theo lịch giờ ảo, theo dõi từng lần chạy | B4 | M | ✅ |
| O3 | **Đổi batch view nguyên khối** (index theo phiên bản + đổi alias) | B4 | S | ✅ |
| O4 | **Bàn giao batch/speed tại `batch_cutoff`** (alias có filter + dọn real-time cũ) | O2, O3, V1, S2 | M | ✅ |
| O5 | **Query API hợp nhất** batch + real-time | O4 | M | ✅ |
| O6 | Feedback loop ML: đánh giá sau mỗi recompute, theo dõi sai số real-time, retrain khi vượt ngưỡng | A2, O2, S2 | M | |
| O7 | Test end-to-end kiến trúc Lambda (`make test-lambda`) | O4, C7 | M | |

**O1: Master dataset bất biến**
- Layout `bronze/historical/year=/month=/` (80% lịch sử) và `bronze/crawl/<source>/ingest_date=/` (S4).
- Job chỉ ghi thêm vào bronze, tên file có `run_id`; bật **versioning** trên bucket MinIO để lỡ ghi đè vẫn
  khôi phục được; credential của batch/stream job chỉ có quyền ghi bronze, không có quyền xoá.
- Tiêu chí xong: test kiểm tra không job nào ghi đè hay xoá object trong `bronze/`.

**O2: Airflow DAG batch recompute** (`airflow/dags/`, job Spark vẫn nằm ở `src/`)
- **Apache Airflow** (image chính thức + provider `apache-spark`, `elasticsearch`), metadata DB PostgreSQL.
- DAG `lambda_recompute`: `compute_cutoff` → `b1_bronze_to_silver` → `b3_batch_views` → `o3_swap_views`
  → `o4_handoff` → `o6_evaluate_model`. Task Spark dùng `SparkSubmitOperator` (connection `spark_default`
  lấy từ `.env`: `local[*]` ở dev, `spark://…` ở cụm); task ES dùng hook Python. `retries=2`, lỗi bước nào thì
  các bước sau không chạy, view cũ vẫn phục vụ.
- **Theo giờ ảo**: lịch DAG tính từ `SIM_SPEEDUP` (1 ngày ảo = `24h / SIM_SPEEDUP`, mặc định 24 phút thật);
  `max_active_runs=1`, `catchup=False`. Trigger tay qua UI/CLI (`make recompute` gọi `airflow dags trigger`)
  cho demo.
- DAG `ml_retrain`: train lại A2, được `o6_evaluate_model` hoặc O6 real-time kích hoạt qua
  `TriggerDagRunOperator` / Airflow REST API.
- DAG `maintenance`: dọn index real-time cũ, xoá batch view cũ hơn 2 phiên bản, kiểm tra bronze bất biến (O1).
- `batch_cutoff` = giờ ảo lúc bắt đầu chạy − biên trễ (`BATCH_LATENESS`, mặc định 6 giờ ảo); B1 chỉ lấy
  bản ghi có event time `< batch_cutoff`.
- `run_id` = Airflow `run_id`; ngoài Airflow UI, mỗi lần chạy còn ghi ES `batch-runs` (`run_id`,
  `batch_cutoff`, thời lượng từng bước, số dòng, trạng thái) để hiện trên Kibana.
- Tiêu chí xong: DAG chạy liên tục ≥ 3 chu kỳ trên dữ liệu mẫu; một task lỗi thì dashboard vẫn đọc view cũ;
  DAG được kiểm tra bằng test import (`DagBag` không lỗi) trong CI.

**O3: Đổi batch view nguyên khối**: B4 ghi vào index mới `batch-<view>-r<run_id>`; khi ghi xong và kiểm
đếm khớp với `gold/` mới đổi alias `batch-<view>` sang index mới trong **một** lệnh `_aliases`; giữ 2 phiên
bản gần nhất để rollback, xoá bản cũ hơn. Dashboard không bao giờ thấy view đang ghi dở.

**O4: Bàn giao batch/speed tại cutoff**
- Index ES `lambda-state`: một document cho mỗi view (`batch_cutoff`, `run_id`, index batch đang dùng).
- Alias hợp nhất (ví dụ `zone-demand`) gồm index batch với **filter `window_start < batch_cutoff`** và index
  real-time với **filter `window_start >= batch_cutoff`**. O2 cập nhật cả hai filter + `lambda-state` trong
  cùng một lệnh `_aliases`, nên không có lúc nào bị đếm trùng hoặc hụt.
- Sau khi đổi alias, dọn real-time view cũ: `delete_by_query` các cửa sổ `< batch_cutoff − giữ lại`
  (`REALTIME_RETENTION`, để còn so sánh batch vs stream cho N4).
- Tiêu chí xong: tổng số chuyến qua alias theo từng giờ = ground truth (sau khử trùng/phiên bản cuối) ở cả
  hai phía của mốc cutoff, trước và sau mỗi lần recompute.

**O5: Query API hợp nhất** (`src/serving/api.py`, FastAPI): `GET /demand?zone=&from=&to=&grain=`,
`GET /kpi?from=&to=`, `GET /forecast?zone=&horizon=`, `GET /lambda/state`. API đọc `lambda-state`, lấy phần
`< cutoff` từ batch và `≥ cutoff` từ real-time, trả kèm `served_from` cho từng khoảng. Đây là thành phần
"query" trong sơ đồ đề bài, dùng được cho ứng dụng điều phối ngoài Kibana.

**O6: Feedback loop ML**
- Sau mỗi recompute: đánh giá mô hình A2 trên dữ liệu mới nhất của batch, ghi `ml-eval`.
- Liên tục: speed layer so sánh số chuyến thực tế với dự báo theo zone × giờ → `ml-forecast-error`.
- Sai số (MAE trượt 24 giờ ảo) vượt ngưỡng → cảnh báo trên K3 và kích hoạt DAG `ml_retrain` (O2). Mô hình lưu `models/demand/v<n>/` trên MinIO kèm metrics; chỉ dùng phiên bản mới nếu tốt hơn.

**O7: Test end-to-end Lambda** (chạy trên dev stack + dữ liệu mẫu, không đưa vào CI vì nặng): chạy simulator
+ crawler + S2 trong N giờ ảo, gọi recompute, rồi kiểm tra (a) tổng qua alias/API khớp ground truth quanh mốc
cutoff; (b) bản sửa đến muộn (C7) được batch sửa đúng; (c) real-time cũ đã được dọn; (d) recompute lỗi giữa
chừng không làm hỏng view đang phục vụ. Chạy lại trên cụm ở M6.

### 4.6 Analytics & ML

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| A1 | Phân tích thống kê & xu hướng (bài toán 2.1) | B3 | M | |
| A2 | Dự báo nhu cầu theo zone × giờ (bài toán 2.3) | B3, B5 | L | ✅* |
| A3 | Phát hiện chuyến gian lận / lỗi đồng hồ (bài toán 2.4) | B1 | M | |
| A4 | Feedback loop: dự báo → ES → dashboard điều phối | A2, V1, O5 | S | ✅* |

\* thuộc critical path của **phần ML**, chạy song song với chuỗi streaming (mục 5).

- **A1**: xu hướng 2016 → nay, mùa vụ giờ/thứ/tháng, top zone/route, tip theo thanh toán, tác động phụ phí
  congestion (2019) và CBD (2025).
- **A2**: Spark MLlib (GBTRegressor/RandomForest) dự báo số chuyến zone × giờ; feature: giờ, thứ, ngày lễ,
  thời tiết, lag 1h/24h/168h. **Train trên 80% lịch sử, đánh giá trên dữ liệu crawl (20%)**: kiểm tra
  out-of-time thật; so với baseline "cùng giờ tuần trước" bằng MAE/RMSE. Dự báo ghi `ml-demand-forecast`.
- **A3**: luật nghiệp vụ (`dq_flags`) + mô hình không giám sát (KMeans/khoảng cách tới tâm cụm trên giá,
  quãng đường, thời lượng, tốc độ); chấm điểm cả chuyến real-time.
- **A4**: dashboard "điều phối": zone sắp thiếu xe = dự báo cao nhưng hiện tại thấp (*decision making
  feedback loop*).

### 4.7 Dữ liệu ngoài

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| X1 | Thời tiết theo giờ NYC 2016 → nay + lịch ngày lễ US | — | S | |
| X2 | Taxi zone shapefile → GeoJSON + tâm zone (cho bản đồ Kibana và G5) | — | S | |

### 4.8 Dashboard (Kibana)

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| K1 | Dashboard tổng quan (batch) | B4, X2 | M | |
| K2 | Dashboard real-time | S2, S3, V1 | M | ✅ |
| K3 | Dashboard ML / điều phối | A2, A3, A4 | S | |
| K4 | Dashboard crawler / nguồn dữ liệu | C0, C5, C6, C8 | S | |

- **K1**: KPI, xu hướng tháng/năm, heatmap giờ × thứ, bản đồ zone, top route, thanh toán/tip, chất lượng
  dữ liệu.
- **K2**: số chuyến theo zone mỗi 5 phút, cảnh báo bất thường, độ trễ pipeline.
- **K3**: dự báo vs thực tế, zone cần điều phối, chuyến nghi gian lận.
- **K4**: throughput từng nguồn, lỗi 429/5xx/401, bản ghi hỏng (DLQ), `crawl_lag` + trạng thái catch-up
  (C6), khoảng dữ liệu mất, cảnh báo đổi schema (C8), số bản sửa/huỷ (C7), kết quả đối
  soát C5: minh hoạ trực tiếp **velocity** và **variety**.

### 4.9 Bàn giao

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| D1 | Script chạy end-to-end (`make up`, `make sim`, `make crawl`, `make batch`, `make stream`), cho dev và cluster | R2, M2 | S | |
| D2 | Báo cáo + slide: kiến trúc, 3V, kết quả phân tích/ML, số liệu hiệu năng trên cụm | A1–A4, K1–K4, M6 | M | ✅ |
| D3 | Kịch bản demo trên cụm nhiều máy (simulator chạy, crawler kéo, dashboard cập nhật, tắt 1 node) | K2, K3, K4, M6, M7 | S | ✅ |

### 4.10 Triển khai nhiều máy (giai đoạn cuối)

Chỉ bắt đầu sau **feature freeze**: mọi feature chạy đúng trên 1 máy. Phần chuẩn bị (M1, M2) làm sớm.

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| M1 | Kiểm kê máy + mạng: danh sách máy, IP Tailscale, phân vai trò, mở port, đồng bộ giờ | — (làm sớm) | S | |
| M2 | Compose + `.env` cho từng vai trò máy: Kafka 3 broker, ES cluster, MinIO distributed, Spark workers, simulator, crawlers | R2 (làm sớm) | M | |
| M3 | Dựng cụm thật (bằng M9) | F, M1, M2, M9 | M | ✅ |
| M4 | Batch đủ dữ liệu: nạp 80% lịch sử (552M chuyến), B1 → B4, train A2 | M3 | M | ✅ |
| M5 | Stream trên cụm: simulator đủ 20% + crawler + S2/S3 trên Spark cluster | M3 | S | ✅ |
| M6 | Tuning + đo đạc: thời gian batch recompute, độ trễ stream, throughput crawler, `SIM_SPEEDUP` tối đa; chạy lại O7 trên cụm | M4, M5 | M | ✅ |
| M7 | Kịch bản chịu lỗi cho demo: tắt 1 broker / 1 worker / 1 node ES / 1 crawler mà không mất dữ liệu | M5 | S | |
| M8 | *(nếu giảng viên yêu cầu)* Phương án HDFS: compose namenode + datanode; data lake chọn qua `DATA_LAKE_URI` (`s3a://…` hoặc `hdfs://…`), chạy B1 trên HDFS để chứng minh | M2 | M | |
| M9 | Cài đặt một lệnh + kiểm tra sau cài: `scripts/deploy.sh <vai-trò>` (hoặc Ansible) cho từng máy; `scripts/healthcheck.py` kiểm Kafka ISR, ES `green`, MinIO đủ node, Spark workers, đồng hồ simulator, crawler `/health`, `lambda-state` | M2 | M | |

### 4.11 Dọn code legacy (không chặn việc khác)

| ID | Feature | Ghi chú |
|---|---|---|
| L1 | Chuyển code benchmark (format/partition/bucketing) và notebook cũ sang `legacy/` hoặc xoá | Sau khi R1/B1 thay thế `trajectory_utils.py` |

---

## 5. Thứ tự thực hiện

### 5.1 Đồ thị phụ thuộc

```mermaid
flowchart LR
    R1[R1 Schema + cleaning]:::cp --> R5[R5 Sample data]:::cp
    R5 --> G0[G0 Simulator core]:::cp --> G1[G1 Curb REST]:::cp --> C1[C1 REST crawler]:::cp
    R2[R2 Dev stack]:::cp --> C0[C0 Crawler framework]:::cp --> C1
    C1 --> S2[S2 Streaming job]:::cp
    R1 --> S1[S1 Source adapters]:::cp --> S2
    R5 --> B1[B1 Bronze→Silver]:::cp
    R3[R3 Bronze 80%] --> B1
    S1 -.->|phần crawl| B1
    B1 --> B3[B3 Batch views]:::cp --> B4[B4 Views→ES]:::cp --> O3[O3 View swap]:::cp --> O2[O2 Airflow DAG]:::cp --> V1[V1 Serving alias]:::cp
    V1 --> O4[O4 Cutoff handoff]:::cp --> O5[O5 Query API]:::cp
    O4 --> O7[O7 Lambda E2E test] --> F
    R3 & S4 --> O1[O1 Immutable bronze]
    O2 & A2 --> O6[O6 ML feedback] --> K3
    O5 --> A4
    M2 --> M9[M9 Deploy + healthcheck] --> M3
    M2 --> M8[M8 HDFS option]
    S2 --> V1
    S2 --> O4
    R2 --> B4
    O5 --> K2[K2 Real-time dashboard]:::cp --> F{{Feature freeze<br/>chạy đúng trên 1 máy}}:::cp
    F --> M3[M3 Dựng cụm]:::cp --> M4[M4 Full batch]:::cp --> M6[M6 Tuning + đo đạc]:::cp
    M3 --> M5[M5 Stream trên cụm]:::cp --> M6
    M6 --> D3[D3 Demo]:::cp --> D2[D2 Report]:::cp
    G0 --> G2[G2 CMT files] --> C2[C2 File crawler]
    G0 --> G3[G3 Push SSE] --> C3[C3 Push crawler]
    G0 --> G4[G4 HTML portal] --> C4[C4 Scraper]
    C0 --> C2 & C3 & C4
    C2 & C3 & C4 --> S2
    C0 --> S4[S4 Archive raw]
    C0 --> C9[C9 Exactly-once] & C8[C8 Schema drift] & C10[C10 Auth]
    C1 --> C6[C6 Backfill] & C7[C7 Corrections]
    C6 & C8 --> K4
    C7 -.->|upsert theo version| B1
    S1 --> C5[C5 Reconciliation] --> K4[K4 Crawler dashboard]
    C0 --> K4 --> F
    S2 --> S3[S3 Anomaly]
    B3 --> S3 --> K2
    B1 --> B2[B2 DQ report]
    B1 --> A3[A3 Fraud]
    B1 --> V2[V2 Ad-hoc SQL]
    B3 --> A1[A1 Trend stats]
    X1[X1 Weather/holiday] --> B5[B5 Enrichment] --> A2[A2 Forecast]
    B1 --> B5
    B3 --> A2 --> A4[A4 Feedback loop] --> K3[K3 ML dashboard]
    A3 --> K3
    V1 --> A4
    B4 --> K1[K1 Overview dashboard]
    X2[X2 Zone GeoJSON] --> K1
    K1 & K3 --> F
    M1[M1 Máy + mạng] --> M3
    M2[M2 Compose cluster] --> M3
    R2 --> M2
    M5 --> M7[M7 Chịu lỗi] --> D3
    classDef cp fill:#ffd6d6,stroke:#c00,stroke-width:2px
```

Ô viền đỏ = critical path.

### 5.2 Critical path: làm nhanh nhất có thể

Các chuỗi tuần tự hội tụ tại **S2/V1** → bàn giao batch/speed (O4) → query API → dashboard real-time →
*feature freeze* → triển khai nhiều máy → demo:

```
Chuỗi nguồn  :  R1 ─► R5 ─► G0 ─► G1 ─┐
Chuỗi crawler:  R2 ─► C0 ─────────────┼─► C1 ─┐
Chuỗi adapter:  R1 ─► S1 ─────────────────────┼─► S2 ─┐
Chuỗi batch  :  R1 ─► R5 ─► B1 ─► B3 ─► B4 ─► O3 ─► O2 ┴─► V1 ─► O4 ─► O5 ─► K2 ─► [FREEZE] ─► M3 ─► M4/M5 ─► M6 ─► D3 ─► D2
```

| Thứ tự | Việc | Vì sao phải nhanh |
|---|---|---|
| 1 | **R1** schema + cleaning (chốt interface ngày 1) | Mọi chuỗi đều bắt đầu từ đây |
| 1′ | **R2** dev stack (song song R1) | Chặn crawler, streaming, serving |
| 2 | **R5 → G0** | Không có lõi simulator thì không có dữ liệu "sống" để crawl |
| 3 | **Spec + fixtures của G1–G4** (ngày 1–2) | Mở khoá C1–C4 và S1 làm song song khi simulator chưa xong |
| 4 | **G1 + C0 → C1** | Nguồn lớn nhất (78% chuyến); đủ để chạy speed layer end-to-end |
| 5 | **B1 (phần lịch sử) → B3 → B4** | Job nặng nhất; nguồn của dashboard, baseline anomaly, ML |
| 6 | **S1 → S2** | Phần khó nhất (nhiều format, watermark, dedupe, checkpoint) |
| 7 | **O3 → O2 → V1 → O4 → O5 → K2** | Ghép hai layer đúng nghĩa Lambda: recompute định kỳ, bàn giao tại cutoff, không trùng/hụt |
| 8 | **M3 → M4/M5 → M6 → D3** | Chạy thật trên nhiều máy; số liệu hiệu năng cho báo cáo |

Mẹo rút ngắn critical path:
- **Spec-first**: G1–G4 commit spec + payload mẫu trước khi code server; C* và S1 code trên fixtures.
- G1 và C1 làm trước (nguồn chiếm 78%); G2–G4 và C2–C4 **không chặn** S2: S2 chạy được với 1 nguồn rồi
  thêm nguồn sau.
- B1 phần lịch sử không chờ crawler; phần dữ liệu crawl ghép vào sau.
- Giai đoạn nhiều máy (M3 → M6) không nén được nhiều (cần cả nhóm, máy thật, mạng ổn định): **đạt feature
  freeze càng sớm càng tốt**, M1/M2 chuẩn bị song song từ trước.

### 5.3 Việc song song (không chặn critical path)

| Track | Việc | Bắt đầu được khi |
|---|---|---|
| Hạ tầng/DevOps | R2, R4, D1, M1, M2 | ngay |
| Nguồn phụ | G2, G3, G4 (+ G5, G6 nếu còn thời gian) | sau G0 |
| Crawler phụ | C2, C3, C4 | sau C0 + spec nguồn |
| Crawler nâng cao | C9, C8, C10 (sau C0); C6, C7 (sau C1) | sau C0 / C1 |
| Đối soát & giám sát | C5, K4, S4 | sau S1 / C0 |
| Dữ liệu ngoài | X1, X2 | ngay |
| Chất lượng dữ liệu | B2 | B1 có dữ liệu |
| Phân tích | A1, V2, A3 | B3 / B1 có dữ liệu |
| ML | B5 → A2 → A4 | B1 + X1; A2 cần B3 |
| Dashboard | Mockup K1–K4 | ngay (dữ liệu mẫu) |
| Điều phối Lambda | O1 (sau R3/S4), O6 (sau A2 + O2), O7 (sau O4) | |
| Triển khai | M8, M9 | sau M2 |
| Dọn dẹp | L1 | sau B1 |

### 5.4 Lộ trình theo giai đoạn

| Giai đoạn | Mục tiêu | Critical path | Song song |
|---|---|---|---|
| 1. Nền tảng & hợp đồng | Schema chuẩn, dev stack, spec + fixtures các nguồn, 80% lịch sử vào bronze | R1, R2, R5, spec G1–G4 | R3, R4, X1, X2, mockup dashboard |
| 2. Nguồn + crawler + batch | Simulator chạy; crawler kéo về Kafka; silver/gold có dữ liệu lịch sử | G0, G1, C0, C1, B1, B3, B4 | G2–G4, C2–C4, C9, C10, S4, B2, A1 |
| 3. Speed layer & hợp nhất | Stream end-to-end vào ES; serving liền mạch; ML | S1, S2, O3, O2, V1, O4, O5, K2 | S3, C5, C6, C7, C8, K4, O1, O6, O7, B5, A2, A3, A4, K1, K3 |
| 4. Triển khai nhiều máy | Toàn bộ trên cụm, dữ liệu đầy đủ | M9, M3, M4, M5, M6 | M7, M8, D1 |
| 5. Bàn giao | Demo + báo cáo | D3, D2 | L1 |

Giai đoạn 1–3 chạy **hoàn toàn trên máy của từng người** (dev stack R2 + dữ liệu mẫu R5).

### 5.5 Phân công 5 người

| Người | Vai trò | Việc (theo thứ tự) | Critical path |
|---|---|---|---|
| **TV1** | Batch lead | R1 → R5 → R3 → B1 → O1 → O2 → B2 → A1 → A3 → O6 → V2 → L1 | ✅ R1, R5, B1, O2 |
| **TV2** | Batch views, serving & dự báo | B3 → B4 → O3 → V1 → O4 → O5 → K1 → B5 → A2 → A4 → K3 | ✅ B3, B4, O3, V1, O4, O5 |
| **TV3** | Speed layer | S1 (adapter 4 nguồn) → S2 → S3 → C5 → K2 → O7 | ✅ S1, S2, K2 |
| **TV4** | Hạ tầng & crawler | R2 → R4 → C0 → C1 → C9 → C10 → C2 → C3 → C6 → C7 → C8 → S4 → K4 → M1 → M2 → M9 → M8 → **dẫn dắt M3–M7** | ✅ R2, C0, C1, M3 → M6 |
| **TV5** | Simulator (nguồn giả lập) | spec + contract G1–G4 → G0 (gồm sửa/huỷ, hạn lưu) → G1 (gồm OAuth2) → G2 → G3 → G4 + C4 → X1 → X2 → (G5, G6) | ✅ G0, G1 |
| Cả nhóm | | Review PR chéo; D3 demo; D2 báo cáo (mỗi người viết phần mình) | ✅ D3, D2 |

Cặp làm việc chặt: **TV5 (nguồn) ↔ TV4 (crawler) ↔ TV3 (adapter)** cùng dựa trên spec + fixtures của
từng nguồn. TV5 viết luôn scraper C4 vì hiểu rõ HTML do mình sinh ra nhất.

Việc từng người trong mỗi giai đoạn:

| Giai đoạn | TV1 (batch) | TV2 (views/serving/ML) | TV3 (speed) | TV4 (hạ tầng/crawler) | TV5 (simulator) |
|---|---|---|---|---|---|
| 1. Nền tảng | **R1**, **R5**, R3 | thiết kế schema batch view + mapping ES | thiết kế adapter + topic + DLQ | **R2**, R4 | **spec + fixtures G1–G4** |
| 2. Nguồn + batch | **B1** (lịch sử), O1 | **B3**, **B4**, **O3** | **S1** trên fixtures | **C0**, **C1**, C9, C10, C2 | **G0**, **G1**, G2 |
| 3. Speed & ML | **O2**, B2, A1, A3, O6; B1 ghép dữ liệu crawl | **V1**, **O4**, **O5**, K1, B5, A2, A4, K3 | **S2**, S3, C5, **K2**, O7; adapter cho `record_version` | C3, C6, C7, C8, S4, K4, M1, M2, M9 | G3, G4 + C4, X1, X2, (G5, G6) |
| 4. Nhiều máy | M4: B1 full 80% | M4: B3/B4 full, train A2 | M5: stream trên cụm | **M3**, M6, M7, M8 | M5: simulator đủ 20% |
| 5. Bàn giao | báo cáo batch | báo cáo serving/ML | báo cáo stream + demo | báo cáo hạ tầng + hiệu năng | báo cáo nguồn/crawler (3V) |

"Hợp đồng" chốt trong **1–2 ngày đầu**, để 5 người code song song mà không chờ nhau:

| Hợp đồng | Chủ sở hữu | Người dùng |
|---|---|---|
| Schema `trips_clean` + chữ ký `read_trip_file()`, `clean_trips()` (R1) | TV1 | TV2, TV3, TV5 |
| Tên biến `.env`, bucket/prefix MinIO, port dịch vụ (R2) | TV4 | tất cả |
| **Spec + payload mẫu + contract máy đọc được từng nguồn G1–G4** | TV5 | TV4 (crawler, C8), TV3 (adapter) |
| **Envelope raw trên Kafka + tên topic `raw.*` + DLQ** (C0) | TV4 | TV3, TV1 (archive → batch) |
| Schema các batch view `gold/*` (B3) | TV2 | TV1, TV3 (baseline S3) |
| Tên index + mapping Elasticsearch (V1) | TV2 | TV3, TV4 (crawler metrics), TV5 |
| Quy ước `batch_cutoff`, `lambda-state`, alias có filter, khoá cửa sổ real-time (O4) | TV2 | TV1 (O2), TV3 (S2) |

Mỗi hợp đồng là một file trong repo (`src/taxi/schema.py`, `.env.example`, `docs/contracts/*.md`,
`tests/fixtures/sources/*`), merge vào `main` trước khi ai đó code dựa trên nó.

---

## 6. Yêu cầu phi chức năng

| Mã | Yêu cầu |
|---|---|
| N1 | **Tái lập**: toàn bộ chạy được từ repo sạch với `.env` + Docker Compose; không hard-code IP/đường dẫn |
| N2 | **Không phụ thuộc môi trường**: cùng một code chạy dev 1 máy và cụm nhiều máy, chỉ khác `.env` + compose file (mục 3.1) |
| N3 | **Idempotent / exactly-once**: chạy lại batch không nhân đôi dữ liệu; streaming có checkpoint; crawler ghi Kafka exactly-once (C9) và tự kéo bù khi bị gián đoạn (C6) |
| N4 | **Nhất quán batch/stream**: cùng dữ liệu đầu vào → cùng số liệu aggregate (test so sánh); truy vấn qua alias/API không đếm trùng, không hụt quanh `batch_cutoff` (O7) |
| N4b | **Phục vụ không gián đoạn**: recompute đang chạy hoặc bị lỗi không làm dashboard/API mất dữ liệu (O3) |
| N5 | **Đúng dữ liệu crawl**: sau chuẩn hoá + khử trùng, dữ liệu crawl khớp ground truth kể cả phiên bản cuối của chuyến bị sửa/huỷ (C5, C7); mọi bản ghi bị loại đều nằm trong DLQ kèm lý do; mất dữ liệu do quá hạn lưu phải được báo, không im lặng |
| N6 | **Simulator tái lập**: cùng seed + cùng cấu hình → cùng payload, cùng rác, cùng sự cố |
| N7 | **Hiệu năng**: trên dev, job chạy xong trên dữ liệu mẫu trong vài phút; trên cụm, B1 full 80% hoàn thành trong một lần chạy, stream end-to-end < 30 s ở `SIM_SPEEDUP` mặc định |
| N8 | **Kiểm thử**: unit test cho R1 (mọi phiên bản schema, mọi cờ DQ) và S1 (fixtures mọi nguồn, mọi loại rác); test tích hợp nhỏ cho G→C→S2; CI chạy `ruff` + `pytest` |
| N9 | **Quy trình git**: branch `feat/…` + Conventional Commits + PR vào `main` (đã bật branch protection) |

---

## 7. Câu hỏi mở cần chốt

1. Giảng viên có chấp nhận nguồn dữ liệu taxi không? (không nằm trong danh sách gợi ý ở mục 3 của đề, danh
   sách chỉ mang tính tham khảo). Có chấp nhận **nguồn giả lập dựng từ dữ liệu thật** cho phần velocity
   không?
2. Deadline, tiêu chí chấm, hình thức báo cáo: chưa có trong PDF, có thể nằm trong
   `Project-registration.xlsx` (nhóm đã chốt 5 thành viên).
3. Có bắt buộc HDFS/Hadoop như sơ đồ đề bài không, hay MinIO (S3) được chấp nhận thay thế? (Nếu bắt buộc:
   làm M8.)
4. Có cần thêm MongoDB, hay Elasticsearch đủ cho serving layer?
5. `SIM_SPEEDUP` và mốc bắt đầu simulator khi demo (chạy hết 37 tháng ở tốc độ 60× mất khoảng 19 ngày
   thật, nên demo sẽ bắt đầu ở một mốc gần cuối hoặc tăng tốc).
6. Ý nghĩa của `request_source` (A, CC, EH…, HV…) và `VendorID` 3/4/5: chờ data dictionary mới của TLC.
7. Giai đoạn nhiều máy: dùng bao nhiêu máy, cấu hình (CPU/RAM/đĩa) từng máy, máy nào chạy dịch vụ nào, và
   có kết nối được với nhau không (Tailscale như project cũ?).
