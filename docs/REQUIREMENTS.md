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
| P3 | Dashboard trực quan giúp hiểu tổng quan dữ liệu | Kibana, dashboard-as-code: nhóm **business** (thị trường & chính sách, real-time, điều phối & dự báo, tài xế & tip, gian lận) và nhóm **hệ thống** (dữ liệu & 3V, crawler, Lambda pipeline) (mục 4.8) |
| P4 | Phân tích: tối thiểu thống kê, khuyến khích ML/AI, giải quyết bài toán thực tế | EDA chi tiết (mục 4.0.1); thống kê xu hướng, tác động chính sách, thu nhập tài xế; ML: dự báo nhu cầu, khuyến nghị điều xe, phát hiện gian lận, phân cụm zone, hành vi tip, phát hiện ngày bất thường (mục 4.6) |
| P5 | Công nghệ gợi ý: Kafka; GG bucket / Elasticsearch / MongoDB; Spark; Kibana | Kafka, MinIO (S3-compatible, đóng vai bucket; **không dùng HDFS**), Elasticsearch, Spark, Kibana, Airflow |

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
| Giá trị cực đoan | pickup năm 2001 và 2098, `trip_distance` 19 triệu dặm, `fare_amount` −133 triệu, `tip_amount` +133 triệu | |
| Dòng trùng chính xác (cùng hãng, giờ đón/trả, zone, quãng đường, tiền) | 124,491 | 0.02% |
| Dòng tiền âm có dòng dương khớp (cặp huỷ/hoàn tiền) | 2,497,015 / 4,967,499 dòng âm | 50% số dòng âm |
| Helix (VendorID 7): dropoff = pickup | 951,144 | 100% dòng của hãng |
| `payment_type = 0` theo năm | 2024: 9.9%, 2025: 23.8%, 2026: 26.5% | |
| Tip tiền mặt không được ghi (`payment_type = 2`, tip = 0) | 99.99% chuyến tiền mặt | |

Chi tiết khảo sát và hệ quả: `docs/DATA_INSIGHTS.md` (EDA v1).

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
| Master dataset | `bronze/` **bất biến, chỉ ghi thêm**: không sửa/xoá; bản sửa đi vào như phiên bản mới. Batch layer luôn tính lại được toàn bộ từ bronze (quy ước trong DC5) |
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
| Xác thực | G1 yêu cầu API key cố định (lấy từ `.env`); thiếu hoặc sai key trả 401 | G1 |
| **Chuyến gian lận có nhãn** | ~0.1% chuyến bị sửa có chủ đích: tăng giá so với quãng đường, đi vòng (quãng đường dài bất thường), tip/phụ phí sai; nhãn **chỉ** nằm trong ground truth, dùng để đánh giá A3 | G1, G2 |

Mỗi nguồn sinh kèm **đáp án (ground truth manifest)**: số chuyến thật theo giờ ảo, danh sách `trip_uid`
bị nhân bản/làm hỏng có chủ đích, và **phiên bản cuối cùng** (`version`, `status`) của mỗi chuyến, để C5
đối soát.

---

## 4. Danh sách feature

Ký hiệu cỡ việc: **S** ≤ 1 ngày, **M** 2–3 ngày, **L** 4–6 ngày (một người). **CP** = nằm trên critical path.

### 4.0 Nền tảng

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| R1 | **Canonical schema + khung làm sạch dùng chung** (quy tắc cụ thể: nhóm DC) | — | M | ✅ |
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
- Khung làm sạch `clean_trips(df, rules)`: áp rulebook (DC1) và sinh `dq_flags`, các cột `is_valid_*`.
  Danh sách cờ và ngưỡng cụ thể do nhóm DC định nghĩa dựa trên EDA (mục 4.0.2).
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

### 4.0.1 Khám phá dữ liệu (EDA)

Mục tiêu: hiểu dữ liệu đủ sâu để (1) đặt quy tắc làm sạch có căn cứ, (2) chọn batch view và biểu đồ
dashboard, (3) chọn bài toán, feature và baseline cho ML.

**EDA v1** (quét nhanh toàn bộ 689M dòng) đã có trong `docs/DATA_INSIGHTS.md`. Nhóm E làm lại **bằng PySpark,
tái lập được, nằm trong repo**, và đào sâu những phần v1 chưa có.

Quy ước:
- Tính toán nằm trong `src/taxi/eda/*.py` (chạy bằng `spark-submit`; trên dev dùng `local[*]` với dữ liệu mẫu
  R5 hoặc toàn bộ dữ liệu). Notebook `notebooks/eda/E<n>_*.ipynb` chỉ đọc kết quả để vẽ và trình bày.
- Kết quả ghi `gold/eda/*` (parquet nhỏ) để vẽ lại và đưa lên Kibana. Một lệnh `make eda` chạy lại tất cả.
- Mỗi phát hiện ghi vào `docs/DATA_INSIGHTS.md` theo mẫu: **quan sát → số liệu → hệ quả** (cho làm sạch,
  ML hoặc dashboard).

| ID | Nội dung | Câu hỏi phải trả lời | Đầu ra | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|---|---|
| E1 | **Profiling từng cột × tháng** | Cột nào thiếu, khi nào, vì sao? Kiểu dữ liệu đổi ở đâu? Mã nào ngoài data dictionary? | `gold/eda/column_profile` | R1 (`read_trip_file`), R5 | S | ✅ |
| E2 | Phân tích đơn biến + outlier | Phân phối từng biến ra sao? Đâu là giá trị bất hợp lý, ngưỡng cắt hợp lý là bao nhiêu? | `gold/eda/distributions`, bảng ngưỡng đề xuất cho DC4 | E1 | M | |
| E3 | Hai biến + tương quan | Biến nào quyết định giá, tip? Tổng tiền có khớp các thành phần không? | Ma trận tương quan, mô hình giá kỳ vọng | E1 | M | |
| E4 | Thời gian | Xu hướng, mùa vụ, ngày bất thường, điểm gãy cấu trúc; dự báo khó đến đâu? | `gold/eda/daily`, `gold/eda/seasonality`, baseline dự báo cho A2 | E1 | M | |
| E5 | Không gian | Nhu cầu tập trung ở đâu, dòng xe lệch thế nào theo giờ, zone nào thay đổi qua các năm? | `gold/eda/zone_*`, ma trận OD, cụm zone | E1, X2 | M | |
| E6 | **Chất lượng, hãng và độ lệch 80/20** | Lỗi nào theo hãng, trùng lặp, cặp huỷ; phân phối 20% giả lập có lệch so với 80% lịch sử? | Danh sách vấn đề + đề xuất quy tắc cho DC1–DC4; PSI/KS theo biến | E1 | S | ✅ |
| E7 | Báo cáo EDA | Tổng hợp, liên kết mỗi phát hiện tới quy tắc DC, feature ML, biểu đồ dashboard | `docs/DATA_INSIGHTS.md` hoàn chỉnh + notebook trình bày | E1–E6 | S | |

Nội dung bắt buộc từng phần:

- **E1**:
  - Với mỗi cột × tháng: kiểu (theo 16 phiên bản schema), tỷ lệ null / 0 / âm, min, max, p0.1, p1, p25,
    p50, p75, p99, p99.9, số giá trị phân biệt.
  - Tần suất mã của `payment_type`, `RatecodeID`, `VendorID`, `store_and_fwd_flag`, `request_source`.
  - Giải thích được các "khoảng null có lý do": `congestion_surcharge` trước 2019, `airport_fee` trước
    2021, `cbd_congestion_fee` trước 2025-01.
- **E2**:
  - Histogram (thang log) của quãng đường, fare, tip, tolls, total, thời lượng, tốc độ, số khách.
  - So sánh ngưỡng theo percentile, theo IQR và theo nghiệp vụ.
  - Gom các "cụm lỗi": fare âm, tip 133 triệu, quãng đường 19 triệu dặm, thời lượng âm hoặc > 24 giờ.
- **E3**:
  - Ma trận tương quan Pearson và Spearman.
  - Giá theo quãng đường và thời lượng, tách theo `RatecodeID` và theo giai đoạn cước (trước/sau 12/2022).
  - Tip theo cách thanh toán và loại chuyến.
  - Kiểm tra `total ≈ fare + extra + mta_tax + tip + tolls + improvement + congestion + airport + cbd`.
- **E4**:
  - Xu hướng năm/tháng; mùa vụ giờ × thứ × tháng; ngày lễ; ngày bất thường (z-score theo cùng thứ).
  - Autocorrelation và baseline dự báo (WAPE của lag 24h, lag 168h, trung bình cùng khung giờ 4 tuần).
  - Các điểm gãy: COVID 2020-03, phụ phí 2019-02, tăng cước 2022-12, phí CBD 2025-01.
- **E5**:
  - Độ tập trung (đường Lorenz, chỉ số Gini), top zone/OD, ma trận OD.
  - Dòng xe ròng (dropoff − pickup) theo zone × giờ.
  - Hồi phục sau COVID theo zone, xu hướng ra ngoại ô năm 2025, sân bay.
  - Phân cụm zone theo profile 168 giờ.
- **E6**:
  - So sánh các hãng (Helix không có giờ trả khách, hoàn tiền của hãng 2, `payment_type = 0` tăng tới 26%).
  - Dòng trùng, cặp huỷ/hoàn tiền, timestamp ngoài tháng.
  - Độ lệch phân phối 80% so với 20% (PSI, KS theo từng biến chính) để biết train/test lệch đến đâu.

Tiêu chí xong nhóm E: mọi số liệu trong `docs/DATA_INSIGHTS.md` tái lập được bằng `make eda`; mọi quy tắc DC
có dẫn chứng từ một phát hiện E.

### 4.0.2 Làm sạch & chuẩn bị dữ liệu (lưu trữ + sẵn sàng cho ML)

Nguyên tắc:

- **Không xoá dữ liệu gốc**: bronze chỉ ghi thêm (DC5); làm sạch sinh ra silver.
- Mỗi dòng bronze nằm ở **đúng một** trong hai nơi:
  - `silver/trips_clean`: gồm cả dòng tốt lẫn dòng bị gắn cờ (`dq_flags`).
  - `silver/trips_quarantine`: dòng hỏng cấu trúc, không parse được, kèm lý do.

  Phải luôn đếm khớp: `bronze = silver + quarantine`.
- **Gắn cờ thay vì xoá**. Mỗi mục đích dùng một cột hợp lệ riêng, vì một dòng xấu với mục đích này vẫn
  có thể dùng cho mục đích khác:
  - `is_valid_demand`: đếm chuyến, nhu cầu.
  - `is_valid_fare`: giá, doanh thu, mô hình giá.
  - `is_valid_duration`: thời lượng, tốc độ.
  - `is_valid_tip`: tip.
- **Quy tắc khai báo** trong `conf/cleaning_rules.yaml`, có version. Mỗi quy tắc gồm `id`, điều kiện, hành
  động (`fix` / `flag` / `quarantine`), các cột `is_valid_*` bị ảnh hưởng, và dẫn chứng EDA. Batch (B1) và
  stream (S2) dùng **cùng một** rulebook.

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| DC1 | **Rulebook + engine**: YAML → biểu thức Spark; sinh `dq_flags array<string>`, `is_valid_*`, `dq_rule_version` | R1, E1, E6 | S | ✅ |
| DC2 | **Chuẩn hoá & sửa lỗi sửa được** (phí chưa áp dụng, mã, múi giờ, dữ liệu thiếu có hệ thống) | DC1 | M | ✅ |
| DC3 | **Khử trùng & ghép cặp huỷ/hoàn tiền** | DC1 | M | ✅ |
| DC4 | **Giá trị bất hợp lý & outlier** (ngưỡng từ E2, giá lệch mô hình từ E3) | DC1, E2, E3 | M | ✅ |
| DC5 | **Lưu trữ silver + quarantine**: layout, partition, nén, ghi idempotent, cột lineage | DC2–DC4 | S | ✅ |
| DC6 | Cổng kiểm tra chất lượng (DQ gates) trong DAG + báo cáo DQ (B2) | B1, E1 | M | |
| DC7 | **Bộ dữ liệu sẵn sàng cho ML** (`ml/*`) + chia train/validation/test theo thời gian | B1, B5, E4, E5 | L | ✅* |

\* critical path của phần ML.

**DC2: Chuẩn hoá & sửa lỗi sửa được**

| Vấn đề (từ EDA) | Xử lý |
|---|---|
| 16 phiên bản schema, `airport_fee` / `Airport_fee` | R1 ép kiểu và gộp tên |
| `congestion_surcharge` null 2016–2018, `airport_fee` null trước 2021, `cbd_congestion_fee` null trước 2025-01 | Điền **0** khi phí **chưa có hiệu lực** tại thời điểm chuyến (theo bảng ngày hiệu lực). Để null và gắn cờ `missing_fee` khi lẽ ra phải có |
| `payment_type = 0` kèm null `passenger_count`, `RatecodeID`, `store_and_fwd_flag` (30M dòng; 24–27% năm 2025–26) | **Không** impute số khách. Map thành `unknown_flex`, gắn cờ `missing_meter_data`, đặt `is_valid_tip` = false. Loại khỏi mọi thống kê về thanh toán và số khách |
| `RatecodeID = 99` (2.5M) hoặc null | Map thành `unknown` |
| VendorID 3/4/5 không có trong data dictionary | Map thành `UNDOCUMENTED_<n>` |
| Helix (VendorID 7): dropoff = pickup ở 100% dòng | `trip_duration_min`, `avg_speed_mph` = null; cờ `no_dropoff_time`; `is_valid_duration` = false. Vẫn dùng để đếm chuyến |
| Tip tiền mặt không được ghi (99.99% = 0) | Cột `tip_recorded` = (`payment_type = 1`); phân tích tip chỉ dùng dòng có `tip_recorded` |
| Timestamp là giờ địa phương, không có offset | Gắn múi giờ `America/New_York`; xử lý giờ lặp/thiếu khi đổi DST |
| Dữ liệu crawl (cent, km, nhiều định dạng ngày…) | Đã quy đổi ở adapter S1 trước khi vào DC |

**DC3: Khử trùng & ghép cặp huỷ**

- **Trùng chính xác** (cùng hãng, giờ đón/trả, zone đón/trả, quãng đường, fare, total): 124,491 dòng. Giữ
  một bản, các bản thừa gắn cờ `duplicate` và loại khỏi mọi thống kê.
- **Cặp huỷ/hoàn tiền**: có 4.97M dòng fare âm, trong đó 2.50M dòng khớp với một dòng dương của cùng chuyến.
  Cả hai dòng của cặp đặt `record_status = voided`: không tính vào số chuyến hay doanh thu. Dòng âm không
  khớp gắn cờ `negative_amount` (điều chỉnh hoặc hoàn một phần): tính vào doanh thu thuần nhưng loại khỏi
  mô hình giá.
- **Dữ liệu crawl**: khử trùng theo `trip_uid`, giữ `record_version` lớn nhất (C7).

**DC4: Giá trị bất hợp lý & outlier** (ngưỡng ban đầu lấy từ EDA v1; E2 chốt lại)

| Quy tắc | Ngưỡng đề xuất | Hành động |
|---|---|---|
| Quãng đường | `≤ 0` hoặc `> 100` dặm (p99.9 = 27.9) | cờ `bad_distance` |
| Thời lượng | `≤ 1` phút, `> 4` giờ (p99 = 64 phút), hoặc dropoff trước pickup | cờ `bad_duration` |
| Tốc độ | `> 80` mph (0.08% số dòng) | cờ `implausible_speed` |
| Số tiền | fare/total `≤ 0` (ngoài cặp huỷ), fare `> $1,000`, tip `> fare` hoặc `> $500`, tolls `> $200` | cờ `bad_amount` |
| Giá lệch mô hình | Phần dư so với giá kỳ vọng `> 5σ`. EDA v1: fare ≈ 2.41 + 2.60 × dặm + 0.50 × phút, σ phần dư = $1.33. Ước lượng lại theo giai đoạn cước và `RatecodeID` | cờ `fare_residual_outlier`: ứng viên gian lận cho A3, **không** loại khỏi doanh thu |
| Tổng tiền không khớp thành phần | `|total − Σ thành phần| > $0.05` | cờ `inconsistent_total` |
| Số khách | `0` hoặc `> 6` | cờ `bad_passenger_count`; số khách = null trong bộ ML |
| Zone | 264/265 (unknown / ngoài NYC) | cờ `unknown_zone` |
| Thời điểm | pickup lệch sang tháng kề | cờ `out_of_period` |
| Thời điểm | pickup ngoài khoảng dữ liệu (như năm 2001, 2098) | **quarantine** |
| Cấu trúc | thiếu cột bắt buộc, kiểu không ép được | **quarantine** |

Ánh xạ cờ → cột hợp lệ được khai báo trong rulebook. Ví dụ: `bad_amount` làm `is_valid_fare` = false nhưng
không ảnh hưởng `is_valid_demand`. EDA v1 ước tính khoảng 96% dòng hợp lệ cho mọi mục đích.

**DC5: Lưu trữ silver**

- **Bronze chỉ ghi thêm**: layout `bronze/historical/year=/month=/` (80% lịch sử) và
  `bronze/crawl/<source>/ingest_date=/` (S4); không job nào ghi đè hay xoá object trong `bronze/`.
- `silver/trips_clean/year=/month=/`: parquet nén ZSTD, file 128–256 MB, sắp xếp theo `pickup_datetime`
  trong mỗi partition (lọc theo thời gian nhanh hơn).
- Ghi bằng *dynamic partition overwrite*: chạy lại không nhân đôi (N3).
- `silver/trips_quarantine/`: dòng hỏng kèm `reject_reason`, file nguồn, vị trí dòng.
- Cột lineage trên mỗi dòng: `source_file`, `source_row`, `trip_uid`, `dq_rule_version`, `batch_run_id`.
- Mặc định dùng parquet và ghi đè các partition bị ảnh hưởng. Nếu upsert bản sửa (C7) quá chậm thì cân
  nhắc Delta Lake hoặc Apache Iceberg.
- Tiêu chí xong: đếm khớp `bronze = silver + quarantine` theo từng file; chạy lại hai lần ra cùng kết quả.

**DC6: Cổng kiểm tra chất lượng** (task trong DAG `lambda_recompute`, ngay sau B1)

- Các kiểm tra:
  - Đếm khớp bronze/silver/quarantine.
  - Tỷ lệ từng cờ theo tháng nằm trong dải kỳ vọng lấy từ E1/E6 (ví dụ `missing_meter_data` ≤ 30%).
  - Cột bắt buộc không null bất thường.
  - Phân phối các biến chính không trôi (PSI < 0.2 so với baseline).
- Mức **error** thì dừng DAG và giữ nguyên view cũ; mức **warn** thì ghi cảnh báo.
- Kết quả ghi `gold/dq_report` và ES `dq-checks`, dùng cho B2 và dashboard chất lượng dữ liệu. Tự viết bằng
  PySpark; dùng Great Expectations nếu nhóm muốn.

**DC7: Bộ dữ liệu sẵn sàng cho ML** (`ml/<dataset>/`, parquet partition theo tháng, kèm `_meta.json`: schema,
khoảng thời gian, số dòng, rule version, cách chia tập; model A2/A3/A8 lưu kèm phiên bản bộ dữ liệu đã dùng)

| Bộ dữ liệu | Grain | Lọc | Feature chính | Nhãn | Dùng cho |
|---|---|---|---|---|---|
| `ml/demand_zone_hour` | zone × giờ, **lưới đầy đủ** kể cả giờ không có chuyến | `is_valid_demand`, bỏ zone 264/265 | Lịch (giờ, thứ, tháng, ngày lễ, trước/sau lễ); lag 1h/24h/168h; trung bình cùng khung giờ 4 tuần; thời tiết (X1); cụm zone (A6); cờ giai đoạn (COVID, sau tăng cước) | Số chuyến đón giờ h+1 … h+3 | A2 |
| `ml/trip_fare` | chuyến | `is_valid_fare` + `is_valid_duration`, `RatecodeID = 1` | Quãng đường, thời lượng, giờ, zone đón/trả, sân bay, tolls, giai đoạn cước | fare (để tính phần dư) | A3 |
| `ml/trip_tip` | chuyến trả bằng thẻ | `is_valid_tip` | Loại chuyến, giờ, zone, hãng, fare | tip %, có/không tip | A8 |

Quy tắc chia tập và chống rò rỉ:

- **Chia theo thời gian, không chia ngẫu nhiên.**
  - Bộ nhu cầu: train 2016-01 → 2022-11, validation 2022-12 → 2023-08, **test = dữ liệu crawl từ 2023-09**
    (phần 20% giả lập). So sánh hai cách xử lý giai đoạn COVID (2020-03 → 2021-06): bỏ hẳn, hoặc giữ kèm cờ.
  - Bộ giá: cước thay đổi 12/2022, nên chỉ train trên dữ liệu sau mốc này (2022-12 → 2023-06), validation
    2023-07 → 2023-08, test là dữ liệu crawl.
- Lag và rolling chỉ dùng dữ liệu trước mốc dự báo; scaler và encoder chỉ fit trên train.
- Thời tiết dùng giá trị quan sát. Bản demo dùng thời tiết thực tế thay cho dự báo thời tiết; báo cáo phải
  ghi rõ giả định này.
- Gian lận hiếm: nhãn lấy từ chuyến gian lận simulator chèn vào có chủ đích (G0) cộng với nhãn theo luật;
  dùng class weight.
- **Một code sinh feature** dùng chung cho train (batch) và chấm điểm real-time (S2/S3), để không lệch
  giữa train và serving.

### 4.1 Nguồn giả lập (simulator)

Một service (`src/simulator/`, FastAPI + background writer), chạy như một "thế giới bên ngoài" độc lập
với hệ thống.

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| G0 | **Lõi simulator**: `trip_uid`, đồng hồ ảo, thư viện chèn rác/sự cố, materialize dữ liệu nguồn, ground truth | R1 (interface), R5 | M | ✅ |
| G1 | Curb REST API (JSON, cursor, API key, 429/5xx, v2 → v3, `updated_since`, truy vấn theo khoảng thời gian) | G0 | M | ✅ |
| G2 | CMT file drop (CSV.gz mỗi 15 phút ảo, nộp lại, file `.tmp`) | G0 | M | |
| G3 | Myle/Helix push (SSE, XML + JSON lines, heartbeat, `Last-Event-ID`) | G0 | M | |
| G4 | TLC public portal (HTML, phân trang, quảng cáo, đổi layout) | G0 | M | |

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
- Chèn **chuyến gian lận có nhãn** (mục 3.2); nhãn chỉ ghi vào ground truth.
- Ground truth manifest theo giờ ảo × nguồn.
- Tiêu chí xong: build lại 2 lần ra kết quả giống hệt; tổng số chuyến các nguồn = 136,557,010.

**G1–G4**: mỗi nguồn có tài liệu spec + **file payload mẫu** (`docs/contracts/sources/<nguồn>.md`,
`tests/fixtures/sources/<nguồn>/`) commit **trước khi cài đặt**, để người viết crawler và adapter làm
song song. Tiêu chí xong: chạy liên tục ≥ 1 giờ thật không lỗi; dữ liệu công bố khớp ground truth.

### 4.2 Crawler (data collection)

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| C0 | **Khung crawler dùng chung**: envelope, checkpoint, retry/backoff, rate limit, dedupe sơ bộ, metrics, ghi Kafka (producer idempotent) | R2 | M | ✅ |
| C1 | Crawler REST cho G1 (poll + cursor, xử lý 429/5xx, đổi version API) | C0, spec G1 | M | ✅ |
| C2 | Crawler file cho G2 (theo dõi listing, tải file mới, bỏ `.tmp`, xử lý file nộp lại) | C0, spec G2 | S | |
| C3 | Crawler push cho G3 (kết nối SSE dài, reconnect với `Last-Event-ID`, lọc heartbeat) | C0, spec G3 | S | |
| C4 | Scraper HTML cho G4 (phân trang, parse bảng, chịu được đổi layout) | C0, spec G4 | M | |
| C5 | Đối soát: dữ liệu đã crawl + chuẩn hoá so với ground truth (thiếu/trùng/hỏng/sai phiên bản theo giờ ảo × nguồn) | S1, G0 | M | |
| C6 | **Backfill / catch-up**: phát hiện khoảng trống, kéo bù song song theo khoảng thời gian trước khi nguồn hết hạn lưu | C0, C1–C3 | M | |
| C7 | **Thu thập bản sửa/huỷ** (incremental theo `updated_since` / file nộp lại) và upsert theo `trip_uid` + `version` | C1, C2, G0 (luồng sửa) | M | |

**C0**: mọi crawler ghi **payload nguyên bản** lên Kafka trong envelope chung
`{source, crawler_id, crawled_at, request{url, status, headers}, content_type, payload}`; trạng thái
(cursor, file đã tải, `Last-Event-ID`) lưu bền (MinIO hoặc Kafka compacted topic), restart không mất/trùng;
xuất metrics (số request, lỗi, độ trễ so với giờ ảo) vào ES `crawler-metrics`. Producer Kafka bật
`enable.idempotence=true`; trùng lặp còn lại do restart được khử theo `trip_uid` ở S2/B1. API key đọc từ
`.env`, không ghi vào log hay envelope.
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

### 4.3 Batch layer

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| B1 | Job bronze → silver (`trips_clean`): parquet lịch sử **+ raw crawl đã archive**, áp DC2–DC5 | R1, DC1–DC5, R3, S1 | M | ✅ |
| B2 | Báo cáo chất lượng dữ liệu (DQ report), tách theo nguồn: đầu ra của DC6 | DC6 | S | |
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
| `zone_net_flow` | zone × giờ × loại ngày | pickup, dropoff, chênh lệch (dòng xe ròng; proxy cung cho A4) |
| `earnings_zone_hour` | zone × giờ × loại ngày | (fare + tip) / phút có khách, số chuyến (A9) |
| `zone_profile_168h` | zone × thứ × giờ | tỷ trọng chuyến đã chuẩn hoá (A6) |

**B4**: ghi các view vào ES, index `batch-<view>`; đồng thời đẩy kết quả EDA (`gold/eda/*`) và kết quả phân
tích (`gold/a*_*`) cho dashboard.

### 4.4 Speed layer

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| S1 | **Adapter theo nguồn**: raw payload (JSON/CSV/XML/HTML) → schema R1; dùng chung cho stream và batch | R1, spec G1–G4 | M | ✅ |
| S2 | Streaming job: Kafka `raw.*` → adapter → clean → window aggregate → ES | S1, C1 | L | ✅ |
| S3 | Phát hiện bất thường real-time | S2, B3 (`zone_hour_baseline`) | M | |
| S4 | Archive raw crawl từ Kafka vào bronze | C0 | S | |

**S1** (`src/taxi/adapters/<nguồn>.py`): bỏ trường rác, quy đổi đơn vị (cent → dollar, km → mile), chuẩn
hoá thời gian về giờ New York, map tên trường theo từng version API, bỏ event không phải chuyến đi, đưa bản
ghi hỏng hoặc lệch schema (version lạ, thiếu trường bắt buộc) vào dead-letter (`raw.dlq`) kèm lý do. Kiểm thử bằng fixtures của G1–G4, chưa cần simulator chạy.

**S2**: `readStream` các topic `raw.*` → S1 → R1 → khử trùng theo `trip_uid` (có watermark) → aggregate
cửa sổ 5 phút (mỗi document có `event_time` và `processed_at`) (tumbling) và 1 giờ (sliding 15 phút) theo zone → ghi ES `realtime-zone-demand` (upsert theo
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
| O2 | **Airflow DAG batch recompute** theo lịch giờ ảo, theo dõi từng lần chạy | B4 | M | ✅ |
| O3 | **Đổi batch view nguyên khối** (index theo phiên bản + đổi alias) | B4 | S | ✅ |
| O4 | **Bàn giao batch/speed tại `batch_cutoff`** (alias có filter + dọn real-time cũ) | O2, O3, V1, S2 | M | ✅ |
| O5 | **Query API hợp nhất** batch + real-time | O4 | M | ✅ |
| O6 | Feedback loop ML: đánh giá sau mỗi recompute, theo dõi sai số real-time, retrain khi vượt ngưỡng | A2, O2, S2 | M | |
| O7 | Test end-to-end kiến trúc Lambda (`make test-lambda`) | O4, C7 | M | |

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
- DAG `maintenance`: dọn index real-time cũ, xoá batch view cũ hơn 2 phiên bản, kiểm tra không có object nào trong `bronze/` bị ghi đè hay xoá (DC5).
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

Mỗi phân tích gắn với một **người dùng** và một **quyết định** cụ thể (mục 1: hỗ trợ điều phối taxi), có
cách đánh giá, và có số liệu nền từ EDA v1 (`docs/DATA_INSIGHTS.md`).

| ID | Bài toán | Người dùng → quyết định | Phương pháp | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|---|---|
| A1 | Thống kê mô tả & xu hướng thị trường 2016 → nay | Quản lý → thị trường tăng/giảm, mùa vụ | Thống kê mô tả, phân rã xu hướng/mùa vụ, độ tập trung không gian | B3, E4, E5 | M | |
| A2 | **Dự báo nhu cầu zone × giờ** | Điều phối viên → chuẩn bị xe cho 1–3 giờ tới | Spark MLlib GBTRegressor trên `ml/demand_zone_hour` | DC7, B5 | L | ✅* |
| A3 | **Phát hiện giá bất thường / gian lận** | Kiểm soát → chuyến/xe cần kiểm tra | Giá kỳ vọng + phần dư, luật nghiệp vụ, KMeans | DC7, E3 | M | |
| A4 | **Khuyến nghị điều xe** (feedback loop) | Điều phối viên → điều xe trống đến zone nào | Chênh lệch cầu dự báo − cung sắp có, xếp hạng Top 10, đo độ chính xác | A2, S2, O5 | M | ✅* |
| A5 | Phát hiện ngày/giờ bất thường & sự kiện | Điều phối, quản lý → hiểu nguyên nhân biến động | z-score theo cùng khung giờ, đối chiếu thời tiết/ngày lễ | B3, B5 | S | |
| A6 | Phân cụm zone theo nhịp hoạt động | Quản lý, ML → nhóm khu vực có hành vi giống nhau | KMeans trên profile 168 giờ đã chuẩn hoá | B3, E5 | S | |
| A7 | Đánh giá tác động chính sách giá | Phân tích chính sách → phí có làm giảm chuyến không | Difference-in-differences (phí congestion 2019, phí CBD 2025) | B3 | M | |
| A8 | Hành vi tip | Tài xế, quản lý → yếu tố nào quyết định tip | Logistic regression / GBT trên `ml/trip_tip` | DC7, E3 | M | |
| A9 | Thu nhập tài xế theo zone × giờ | Tài xế → nên chạy giờ nào, ở đâu | $/phút có khách + khoảng tin cậy (bootstrap) | B3 | S | |

\* thuộc critical path của **phần ML**, chạy song song với chuỗi streaming (mục 5).

**A1: Thống kê & xu hướng**
- KPI theo tháng/năm: số chuyến, doanh thu, fare/total trung bình, quãng đường, thời lượng, tốc độ.
- Phân rã xu hướng và mùa vụ (giờ × thứ × tháng). Ghi nhận các điểm gãy: COVID 2020-03, tăng cước 2022-12.
- Độ tập trung không gian (top N zone, đường Lorenz), tỷ trọng Manhattan / sân bay / ngoại ô, thị phần hãng.
- Đầu ra: `gold/a1_*`, ES `analytics-trend`, dùng cho K1. Kết luận chính ghi vào `docs/DATA_INSIGHTS.md`.

**A2: Dự báo nhu cầu**
- Dùng bộ `ml/demand_zone_hour` (DC7). Feature: lịch, ngày lễ, thời tiết, lag 1h/24h/168h, trung bình cùng
  khung giờ 4 tuần, cụm zone (A6), cờ giai đoạn. Dự báo h+1 … h+3.
- **Train/validation trên 80% lịch sử, test trên dữ liệu crawl (20%)**: kiểm tra out-of-time thật.
- Phải thắng baseline tốt nhất của EDA: trung bình cùng khung giờ 4 tuần, WAPE 19.3% (60 zone lớn nhất,
  năm 2024). Báo cáo WAPE/MAE theo cụm zone và theo giờ.
- Dự báo ghi ES `ml-demand-forecast`; model lưu `models/demand/v<n>/` kèm metrics và phiên bản dữ liệu.

**A3: Giá bất thường / gian lận**
- Giá kỳ vọng ước lượng trên `ml/trip_fare` theo giai đoạn cước và `RatecodeID`. EDA v1: giá gần như tất
  định, σ phần dư = $1.33.
- Điểm bất thường = kết hợp (1) phần dư chuẩn hoá, (2) luật: tốc độ > 80 mph, tip > fare, `inconsistent_total`,
  (3) khoảng cách tới tâm cụm KMeans trên giá, quãng đường, thời lượng, tốc độ.
- Đánh giá bằng **nhãn thật**: chuyến gian lận simulator chèn có chủ đích (G0) → precision/recall, PR-AUC.
- Chấm điểm cả batch (`gold/a3_suspicious_trips`) lẫn real-time (S3) → ES `ml-fraud-scores`.

**A4: Khuyến nghị điều xe** (*decision making feedback loop*)
- Dữ liệu TLC không có vị trí xe trống, nên dùng proxy (ghi rõ giả định trong báo cáo):
  - **Cung sắp có** của zone = số chuyến trả khách tại zone trong 30 phút gần nhất (S2).
  - **Cầu** = dự báo A2 cho 1 giờ tới, kết hợp mức hiện tại (S2).
  - **Chênh lệch** = cầu − cung; xếp hạng **Top 10 zone nên điều xe**, kèm lý do (cao điểm, sân bay,
    thời tiết, ngày bất thường).
- **Khép vòng**: mỗi khuyến nghị lưu vào ES `dispatch-recommendations` (thời điểm, zone, chênh lệch dự kiến).
  Một giờ sau đối chiếu với nhu cầu thực tế → precision@10; sai số cao thì O6 kích hoạt retrain.
- Phục vụ qua O5 (`GET /dispatch/top`) và K3.

**A5: Ngày/giờ bất thường & sự kiện**
- z-score theo cùng thứ và khung giờ (8 tuần trước), ở cấp thành phố và cấp zone.
- Gắn nhãn nguyên nhân khi trùng ngày lễ, thời tiết xấu (X1), mốc chính sách. Liệt kê riêng các ngày
  **chưa giải thích được** (ví dụ 2025-07-02, z = −13).
- Đầu ra: `gold/a5_anomalies` và index `events` (dùng làm annotation trên dashboard, K8).

**A6: Phân cụm zone**
- Profile 168 giờ (thứ × giờ) đã chuẩn hoá của mỗi zone → KMeans, chọn k bằng silhouette.
- Đặt tên cụm theo đặc trưng (văn phòng, dân cư, giải trí đêm, sân bay…). Cụm là feature cho A2 và bộ lọc
  cho dashboard.

**A7: Tác động chính sách giá**
- Phí CBD (2025-01-05): nhóm xử lý = chuyến trong/vào 19 zone CBD; nhóm đối chứng = chuyến ngoài CBD; so
  sánh trước/sau, kiểm tra giả định xu hướng song song.
- Phụ phí congestion (2019-02): chuyến nội Manhattan so với nhóm còn lại.
- Chỉ số: số chuyến, tốc độ, giá trung bình. EDA v1: tốc độ trong CBD không đổi (7.10 mph), chuyến vào CBD
  tăng 10%.

**A8: Hành vi tip**: chỉ dùng chuyến thanh toán thẻ (`is_valid_tip`). Mô hình có tip / không tip và tip %
theo loại chuyến, giờ, zone, hãng, fare. Trọng tâm: giải thích vì sao chuyến đón ngoài Manhattan có 60.7%
không tip (so với 4.5% nội Manhattan).

**A9: Thu nhập tài xế**: (fare + tip) / phút có khách theo zone × giờ × loại ngày, kèm khoảng tin cậy
bootstrap. Ghi rõ giới hạn: chưa tính thời gian chờ khách hay xếp hàng ở sân bay.

### 4.7 Dữ liệu ngoài

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| X1 | Thời tiết theo giờ NYC 2016 → nay + lịch ngày lễ US | — | S | |
| X2 | Taxi zone shapefile → GeoJSON + tâm zone (cho bản đồ Kibana) | — | S | |

### 4.8 Dashboard (Kibana)

Dashboard chia hai nhóm: **business** (giúp ra quyết định) và **hệ thống** (chứng minh kiến trúc và 3V).
Mỗi biểu đồ phải ghi rõ: loại chart, index, trường dữ liệu, và câu hỏi nó trả lời.

| ID | Dashboard | Nhóm | Người xem | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|---|---|
| K0 | Tổng quan dữ liệu & 3V | Hệ thống | Giảng viên, cả nhóm | E1, E2, E6, DC6, K8 | M | |
| K1 | Thị trường & chính sách | Business | Quản lý | B4, X2, A1, A7, K8 | M | |
| K2 | **Real-time: nhu cầu hiện tại** | Business | Điều phối viên | S2, S3, O5, K8 | M | ✅ |
| K3 | Điều phối & dự báo | Business | Điều phối viên | A2, A4, O6 | M | |
| K4 | Crawler & nguồn dữ liệu | Hệ thống | Kỹ sư dữ liệu | C0, C5, C6, C7 | S | |
| K5 | Lambda & pipeline | Hệ thống | Kỹ sư dữ liệu | O2, O4, DC6 | S | |
| K6 | Tài xế & tip | Business | Tài xế | A8, A9 | S | |
| K7 | Kiểm soát gian lận & bất thường | Business | Kiểm soát | A3, A5, S3 | S | |
| K8 | **Nền tảng dashboard**: dashboard-as-code + quy ước chung | — | — | R2, V1 | S | (cần trước K2) |

- **K0: Tổng quan dữ liệu & 3V**
  - Volume: chuyến và dung lượng theo tháng/năm, tách 80% lịch sử với 20% giả lập.
  - Variety: timeline 16 phiên bản schema, tỷ trọng từng nguồn và định dạng.
  - Velocity: throughput hiện tại so với `SIM_SPEEDUP`.
  - Chất lượng: heatmap tỷ lệ null theo cột × tháng, cờ DQ theo thời gian, khuyết điểm theo hãng.
  - Phân phối (từ `gold/eda/distributions`): quãng đường, giá, thời lượng, tốc độ, số khách.
- **K1: Thị trường & chính sách**
  - Chuyến và doanh thu theo tháng 2016 → nay, có annotation sự kiện; giá trung bình mỗi chuyến.
  - Heatmap giờ × thứ, mùa vụ theo tháng; thị phần hãng.
  - Bản đồ chuyến đón theo zone, đường cong tập trung; tỷ trọng ngoài Manhattan theo năm.
  - Kết quả A7: trước/sau phí CBD và phí 2019.
- **K2: Real-time** (tự làm mới 5–10 giây)
  - Bản đồ số chuyến theo zone mỗi 5 phút; cung sắp có (dropoff 30 phút gần nhất).
  - Cảnh báo bất thường (S3); độ trễ pipeline.
- **K3: Điều phối & dự báo**
  - Bản đồ chênh lệch cung–cầu; bảng Top 10 zone nên điều xe kèm lý do.
  - Dự báo so với thực tế; precision@10 của khuyến nghị theo thời gian; sai số mô hình (O6).
- **K4: Crawler & nguồn dữ liệu**: throughput từng nguồn, lỗi 429/5xx, bản ghi hỏng (DLQ), `crawl_lag`
  và trạng thái catch-up (C6), khoảng dữ liệu mất, số bản sửa/huỷ (C7), kết quả đối soát C5.
- **K5: Lambda & pipeline**: các lần chạy Airflow (`batch-runs`), mốc `batch_cutoff`, phần nào đang phục vụ
  từ batch và phần nào từ real-time, so sánh batch vs stream (N4), kết quả DQ gate (DC6).
- **K6: Tài xế & tip**: $/phút theo zone × giờ (A9), sân bay so với nội thành, tốc độ theo giờ, tip % theo
  loại chuyến/giờ/zone, tỷ lệ không tip (A8).
- **K7: Gian lận & bất thường**: danh sách chuyến nghi vấn kèm điểm số, phân bố theo hãng/zone/thời gian
  (A3); lịch ngày bất thường kèm nguyên nhân (A5); cảnh báo real-time (S3).

**K8: Nền tảng dashboard** (bắt buộc, làm sớm)
- **Dashboard-as-code**: saved objects (`.ndjson`) lưu trong `kibana/`, script `scripts/kibana_sync.py`
  import/export, kèm data view và mapping. Dựng lại trên máy hoặc cụm khác bằng một lệnh (N1).
- **Time field**: index batch dùng event time. Index real-time có thêm `processed_at` (giờ thật) làm time
  field cho K2; nếu không, Kibana lọc "15 phút gần nhất" theo giờ thật sẽ không thấy dữ liệu năm 2023–2026.
- Index `events` cho annotation: COVID, tăng cước 2022-12, phí 2019/2025, mốc 80/20, ngày lễ, ngày bất
  thường (A5).
- Index `trips-sample` (khoảng 1% chuyến + toàn bộ chuyến bị gắn cờ) để Discover và drill-down. ES không
  chứa toàn bộ 689M dòng thô.
- Quy ước chung: bộ lọc dùng chung (thời gian, borough, zone, cụm zone, hãng, nguồn), màu cố định cho từng
  hãng và nguồn, đơn vị ghi trong tiêu đề, panel markdown "nhận xét chính" ở mỗi dashboard.
- Script chụp ảnh dashboard (Kibana Reporting hoặc Playwright) cho báo cáo và slide.

### 4.9 Bàn giao

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| D1 | Script chạy end-to-end (`make up`, `make sim`, `make crawl`, `make batch`, `make stream`, `make eda`), cho dev và cluster | R2, M2 | S | |
| D2 | Báo cáo + slide: kiến trúc, 3V, EDA, làm sạch, kết quả phân tích/ML, số liệu hiệu năng trên cụm | A1–A9, K0–K7, M6 | M | ✅ |
| D3 | Kịch bản demo trên cụm nhiều máy (simulator chạy, crawler kéo, dashboard cập nhật, tắt 1 node) | K2, K3, K4, K5, M6, M7 | S | ✅ |

### 4.10 Triển khai nhiều máy (giai đoạn cuối)

Chỉ bắt đầu sau **feature freeze**: mọi feature chạy đúng trên 1 máy. Phần chuẩn bị (M1, M2, M9) làm sớm.
Lưu trữ dùng **MinIO distributed**; không làm phương án HDFS.

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| M1 | Kiểm kê máy + mạng: danh sách máy, IP Tailscale, phân vai trò, mở port, đồng bộ giờ | — (làm sớm) | S | |
| M2 | Compose + `.env` cho từng vai trò máy: Kafka 3 broker, ES cluster, MinIO distributed, Spark workers, Airflow, simulator, crawlers | R2 (làm sớm) | M | |
| M9 | Cài đặt một lệnh + kiểm tra sau cài: `scripts/deploy.sh <vai-trò>` cho từng máy; `scripts/healthcheck.py` kiểm Kafka ISR, ES `green`, MinIO đủ node, Spark workers, Airflow, đồng hồ simulator, crawler `/health`, `lambda-state` | M2 | M | |
| M3 | Dựng cụm thật (bằng M9) | F, M1, M2, M9 | M | ✅ |
| M4 | Batch đủ dữ liệu: nạp 80% lịch sử (552M chuyến), B1 → B4, DC7, train A2 | M3 | M | ✅ |
| M5 | Stream trên cụm: simulator đủ 20% + crawler + S2/S3 trên Spark cluster | M3 | S | ✅ |
| M6 | Tuning + đo đạc: thời gian batch recompute, độ trễ stream, throughput crawler, `SIM_SPEEDUP` tối đa; chạy lại O7 trên cụm | M4, M5 | M | ✅ |
| M7 | Kịch bản chịu lỗi cho demo: tắt 1 broker / 1 worker / 1 node ES / 1 crawler mà không mất dữ liệu | M5 | S | |

### 4.11 Dọn code legacy (không chặn việc khác)

| ID | Feature | Ghi chú |
|---|---|---|
| L1 | Chuyển code benchmark (format/partition/bucketing) và notebook cũ sang `legacy/` hoặc xoá | Sau khi R1/B1 thay thế `trajectory_utils.py` |

### 4.12 Đã loại khỏi phạm vi

Các feature dưới đây đã được xem xét và **loại** vì quá mức cần thiết cho project, hoặc trùng chức năng với
feature khác. Phần nhỏ đáng giữ đã được gộp vào feature khác.

| Feature đã loại | Lý do | Phần giữ lại |
|---|---|---|
| G5 GPS telemetry | Toạ độ nội suy là dữ liệu bịa, trái nguyên tắc nguồn giả lập dựng từ dữ liệu thật | — |
| G6 Phản hồi khách dạng văn bản | Văn bản sinh theo template là dữ liệu bịa, không phục vụ bài toán nào | — |
| C8 Phát hiện đổi schema lúc crawl | Trùng chức năng với adapter S1 + DLQ | S1 đưa payload lệch schema vào DLQ kèm lý do |
| C9 Exactly-once bằng Kafka transaction | Khử trùng theo `trip_uid` ở S2/B1 đã cho kết quả đúng | Producer idempotent trong C0 |
| C10 OAuth2 + xoay vòng secret | Không tăng giá trị cho project | API key cố định trong `.env` (G1, C1) |
| O1 Bronze bất biến (versioning, IAM) | Quá mức cho project | Quy ước bronze chỉ ghi thêm (DC5) |
| DC8 Lineage + checksum | Quá mức cho project | Cột lineage (DC5), `_meta.json` (DC7) |
| M8 Phương án HDFS | Đã chốt dùng MinIO | — |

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
    R5 --> E1[E1 + E6 Profiling + DQ EDA]:::cp --> DC[DC1–DC5 Cleaning + silver]:::cp --> B1[B1 Bronze→Silver]:::cp
    R5 --> E2[E2–E5 EDA chi tiết] --> E7[E7 EDA report]
    E1 --> E7
    DC --> S2
    R3[R3 Bronze 80%] --> B1
    S1 -.->|phần crawl| B1
    B1 --> DC6[DC6 DQ gates] --> B2[B2 DQ report]
    B1 --> B3[B3 Batch views]:::cp --> B4[B4 Views→ES]:::cp --> O3[O3 View swap]:::cp --> O2[O2 Airflow DAG]:::cp --> V1[V1 Serving alias]:::cp
    V1 --> O4[O4 Cutoff handoff]:::cp --> O5[O5 Query API]:::cp --> K2[K2 Real-time dashboard]:::cp
    S2 --> V1
    S2 --> O4
    R2 --> B4
    R2 --> K8[K8 Dashboard platform] --> K2
    V1 --> K8
    K2 --> F{{Feature freeze<br/>chạy đúng trên 1 máy}}:::cp
    F --> M3[M3 Dựng cụm]:::cp --> M4[M4 Full batch]:::cp --> M6[M6 Tuning + đo đạc]:::cp
    M3 --> M5[M5 Stream trên cụm]:::cp --> M6
    M6 --> D3[D3 Demo]:::cp --> D2[D2 Report]:::cp
    G0 --> G2[G2 CMT files] --> C2[C2 File crawler]
    G0 --> G3[G3 Push SSE] --> C3[C3 Push crawler]
    G0 --> G4[G4 HTML portal] --> C4[C4 Scraper]
    C0 --> C2 & C3 & C4
    C2 & C3 & C4 --> S2
    C0 --> S4[S4 Archive raw]
    C1 --> C6[C6 Backfill] & C7[C7 Corrections]
    C7 -.->|upsert theo version| B1
    S1 --> C5[C5 Reconciliation] --> K4[K4 Crawler dashboard]
    C6 --> K4
    S2 --> S3[S3 Real-time anomaly]
    B3 --> S3 --> K2
    O4 --> O7[O7 Lambda E2E test] --> F
    B1 --> V2[V2 Ad-hoc SQL]
    X1[X1 Weather/holiday] --> B5[B5 Enrichment]
    B1 --> B5
    B1 --> DC7[DC7 ML datasets]
    B5 --> DC7
    DC7 --> A2[A2 Forecast] & A3[A3 Fraud] & A8[A8 Tip]
    B3 --> A1[A1 Trend] & A5[A5 Anomaly days] & A6[A6 Zone clusters] & A7[A7 Policy DiD] & A9[A9 Earnings]
    A6 --> A2
    A2 --> A4[A4 Dispatch] --> K3[K3 Dispatch dashboard]
    O5 --> A4
    A2 & O2 --> O6[O6 ML feedback] --> K3
    E1 --> K0[K0 Data & 3V dashboard]
    DC6 --> K0
    A1 & A7 --> K1[K1 Market dashboard]
    X2[X2 Zone GeoJSON] --> K1
    O2 & O4 --> K5[K5 Lambda dashboard]
    A8 & A9 --> K6[K6 Driver dashboard]
    A3 & A5 --> K7[K7 Fraud dashboard]
    K0 & K1 & K3 & K4 & K5 & K6 & K7 --> F
    M1[M1 Máy + mạng] --> M3
    R2 --> M2[M2 Compose cluster] --> M9[M9 Deploy + healthcheck] --> M3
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
Chuỗi batch  :  R1 ─► R5 ─► E1/E6 ─► DC1–DC5 ─► B1 ─► B3 ─► B4 ─► O3 ─► O2 ┴─► V1 ─► O4 ─► O5 ─► K2 ─► [FREEZE] ─► M3 ─► M4/M5 ─► M6 ─► D3 ─► D2
Chuỗi ML     :  B1 ─► B5 ─► DC7 ─► A2 ─► A4 ─► K3 ─► [FREEZE]
```

| Thứ tự | Việc | Vì sao phải nhanh |
|---|---|---|
| 1 | **R1** schema + khung làm sạch (chốt interface ngày 1) | Mọi chuỗi đều bắt đầu từ đây |
| 1′ | **R2** dev stack (song song R1) | Chặn crawler, streaming, serving, Airflow |
| 2 | **R5 → G0** | Không có lõi simulator thì không có dữ liệu "sống" để crawl |
| 3 | **Spec + fixtures của G1–G4** (ngày 1–2) | Mở khoá C1–C4 và S1 làm song song khi simulator chưa xong |
| 4 | **G1 + C0 → C1** | Nguồn lớn nhất (78% chuyến); đủ để chạy speed layer end-to-end |
| 4′ | **E1/E6 → DC1–DC5** | Quy tắc làm sạch phải có căn cứ từ EDA trước khi chạy B1 trên toàn bộ dữ liệu. EDA v1 đã có, nên DC bắt đầu được ngay ngày 1 |
| 5 | **B1 (phần lịch sử) → B3 → B4** | Job nặng nhất; nguồn của dashboard, baseline anomaly, ML |
| 6 | **S1 → S2** | Phần khó nhất (nhiều format, watermark, dedupe, checkpoint) |
| 7 | **O3 → O2 → V1 → O4 → O5 → K2** | Ghép hai layer đúng nghĩa Lambda: recompute định kỳ, bàn giao tại cutoff, không trùng/hụt |
| 7′ | **B5 → DC7 → A2 → A4** | Chuỗi dài nhất của phần ML (A2 cỡ L); phải bắt đầu ngay khi B1 có dữ liệu lịch sử |
| 8 | **M3 → M4/M5 → M6 → D3** | Chạy thật trên nhiều máy; số liệu hiệu năng cho báo cáo |

Mẹo rút ngắn critical path:
- **Spec-first**: G1–G4 commit spec + payload mẫu trước khi code server; C* và S1 code trên fixtures.
- G1 và C1 làm trước (nguồn chiếm 78%); G2–G4 và C2–C4 **không chặn** S2: S2 chạy được với 1 nguồn rồi
  thêm nguồn sau.
- B1 phần lịch sử không chờ crawler; phần dữ liệu crawl ghép vào sau.
- Rulebook DC là file cấu hình: B1 chạy với bản rule đầu tiên, các rule sau bổ sung không cần sửa code B1.
- K8 (quy ước + dashboard-as-code) làm sớm để các dashboard làm song song mà vẫn thống nhất.
- Giai đoạn nhiều máy (M3 → M6) không nén được nhiều (cần cả nhóm, máy thật, mạng ổn định): **đạt feature
  freeze càng sớm càng tốt**, M1/M2/M9 chuẩn bị song song từ trước.

### 5.3 Việc song song (không chặn critical path)

| Track | Việc | Bắt đầu được khi |
|---|---|---|
| Hạ tầng/DevOps | R2, R4, D1, M1, M2, M9 | ngay |
| Nguồn phụ | G2, G3, G4 | sau G0 |
| Crawler phụ | C2, C3, C4 | sau C0 + spec nguồn |
| Crawler nâng cao | C6, C7 | sau C1 |
| Đối soát & giám sát | C5, S4, K4 | sau S1 / C0 |
| Dữ liệu ngoài | X1, X2 | ngay |
| EDA chi tiết | E2, E3, E4, E5 → E7 | sau R5 (mẫu); chạy lại trên toàn bộ dữ liệu |
| Chất lượng dữ liệu | DC6 → B2 | B1 có dữ liệu |
| Phân tích thống kê | A1, A5, A6, A7, A9, V2 | B3 có dữ liệu |
| ML | DC7 → A2, A3, A8; A4, O6 | B1 + B5 |
| Dashboard | K8 trước; K0, K1, K4–K7 | K8 xong; dựng trên dữ liệu mẫu rồi nối dữ liệu thật |
| Điều phối Lambda | O6 (sau A2 + O2), O7 (sau O4) | |
| Dọn dẹp | L1 | sau B1 |

### 5.4 Lộ trình theo giai đoạn

| Giai đoạn | Mục tiêu | Critical path | Song song |
|---|---|---|---|
| 1. Nền tảng & hợp đồng | Schema chuẩn, dev stack, EDA nền, rulebook, spec + fixtures các nguồn, 80% lịch sử vào bronze | R1, R2, R5, E1, E6, DC1–DC4, spec G1–G4 | R3, R4, E2–E5 (mẫu), X1, X2, K8 (quy ước) |
| 2. Nguồn + crawler + batch | Simulator chạy; crawler kéo về Kafka; silver/gold có dữ liệu lịch sử | G0, G1, C0, C1, DC5, B1, B3, B4 | G2–G4, C2, C3, S1, S4, DC6, B2, B5, E3, E5, O2 |
| 3. Speed, ML & dashboard | Stream end-to-end vào ES; serving liền mạch; ML; mọi dashboard | S2, O3, O2, V1, O4, O5, K2, DC7, A2, A4 | C4–C7, S3, O6, O7, A1, A3, A5–A9, E7, K0, K1, K3–K7, V2, M1, M2, M9 |
| 4. Triển khai nhiều máy | Toàn bộ trên cụm, dữ liệu đầy đủ | M3, M4, M5, M6 | M7, D1 |
| 5. Bàn giao | Demo + báo cáo | D3, D2 | L1 |

Giai đoạn 1–3 chạy **hoàn toàn trên máy của từng người** (dev stack R2 + dữ liệu mẫu R5).

### 5.5 Phân công 5 người

Khối lượng ước tính theo cỡ việc (S = 1, M = 2.5, L = 5 ngày-người), chưa tính M3–M7, D2, D3 làm chung.

| Người | Vai trò | Khối lượng | Critical path |
|---|---|---|---|
| **TV1** | Dữ liệu & chất lượng: EDA nền, làm sạch, bronze → silver | ~30 ngày | R1, R5, E1, E6, DC1–DC5, B1 |
| **TV2** | Serving & dự báo: batch views, bàn giao Lambda, query API, ML dự báo, điều phối | ~31 ngày | B3, B4, O3, V1, O4, O5, DC7, A2, A4 |
| **TV3** | Speed layer & phát hiện bất thường: adapter, streaming, gian lận, tip, thu nhập | ~29 ngày | S1, S2, K2 |
| **TV4** | Hạ tầng, crawler & Airflow; dẫn dắt triển khai nhiều máy | ~29 ngày + M3–M7 | R2, C0, C1, O2, M3 → M6 |
| **TV5** | Simulator & phân tích thị trường | ~29 ngày | G0, G1 |

**TV1: Dữ liệu & chất lượng**

| Thứ tự | Feature | Cỡ | Đầu ra chính |
|---|---|---|---|
| 1 | R1 Canonical schema + khung làm sạch | M | `src/taxi/schema.py`, `read_trip_file()`, `clean_trips()` |
| 2 | R5 Dữ liệu mẫu | S | `dataset/sample/` |
| 3 | R3 Nạp 80% lịch sử vào bronze | S | `bronze/historical/` |
| 4 | E1 Profiling cột × tháng | S | `gold/eda/column_profile` |
| 5 | E6 Chất lượng, hãng, lệch 80/20 | S | Danh sách vấn đề + quy tắc đề xuất |
| 6 | DC1 Rulebook + engine | S | `conf/cleaning_rules.yaml` |
| 7 | DC2 Chuẩn hoá & sửa lỗi sửa được | M | Quy tắc fix |
| 8 | DC3 Khử trùng & cặp huỷ | M | Quy tắc `duplicate`, `voided` |
| 9 | DC4 Outlier & giá trị bất hợp lý | M | Quy tắc flag/quarantine |
| 10 | DC5 Lưu trữ silver + quarantine | S | `silver/trips_clean`, `silver/trips_quarantine` |
| 11 | B1 Bronze → silver (lịch sử, sau đó ghép dữ liệu crawl) | M | Job Spark |
| 12 | DC6 DQ gates | M | Task trong DAG, ES `dq-checks` |
| 13 | B2 Báo cáo DQ | S | `gold/dq_report` |
| 14 | E2 Đơn biến + outlier | M | `gold/eda/distributions` |
| 15 | E7 Báo cáo EDA | S | `docs/DATA_INSIGHTS.md` hoàn chỉnh |
| 16 | K0 Dashboard dữ liệu & 3V | M | Saved objects trong `kibana/` |
| 17 | V2 Spark SQL ad-hoc | S | Notebook truy vấn |
| 18 | L1 Dọn code legacy | S | `legacy/` |
| Cụm | M4: B1 trên toàn bộ 80% lịch sử + DQ gates | | |

**TV2: Serving & dự báo**

| Thứ tự | Feature | Cỡ | Đầu ra chính |
|---|---|---|---|
| 1 | B3 Batch views | M | `gold/*` |
| 2 | B4 Views → Elasticsearch | S | Index `batch-*` |
| 3 | O3 Đổi batch view nguyên khối | S | Index theo phiên bản + alias |
| 4 | V1 Index + alias hợp nhất | S | Mapping, alias |
| 5 | O4 Bàn giao tại `batch_cutoff` | M | `lambda-state`, alias có filter |
| 6 | O5 Query API | M | `src/serving/api.py` |
| 7 | E4 EDA thời gian | M | `gold/eda/daily`, baseline dự báo |
| 8 | B5 Enrichment zone + thời tiết + ngày lễ | S | Cột enrichment trong silver/gold |
| 9 | DC7 Bộ dữ liệu ML | L | `ml/demand_zone_hour`, `ml/trip_fare`, `ml/trip_tip` |
| 10 | A2 Dự báo nhu cầu | L | Model + ES `ml-demand-forecast` |
| 11 | A4 Khuyến nghị điều xe | M | ES `dispatch-recommendations`, precision@10 |
| 12 | O6 Feedback loop ML | M | `ml-eval`, `ml-forecast-error`, kích hoạt `ml_retrain` |
| 13 | K3 Dashboard điều phối & dự báo | M | Saved objects |
| Cụm | M4: B3/B4 trên toàn bộ dữ liệu, DC7, train A2 | | |

**TV3: Speed layer & phát hiện bất thường**

| Thứ tự | Feature | Cỡ | Đầu ra chính |
|---|---|---|---|
| 1 | S1 Adapter 4 nguồn (+ DLQ cho payload lệch schema) | M | `src/taxi/adapters/` |
| 2 | E3 EDA hai biến + mô hình giá kỳ vọng | M | Ma trận tương quan, mô hình giá |
| 3 | S2 Streaming job | L | ES `realtime-*` (có `processed_at`) |
| 4 | S3 Bất thường real-time | M | ES `realtime-alerts` |
| 5 | C5 Đối soát với ground truth | M | Báo cáo thiếu/trùng/hỏng |
| 6 | K2 Dashboard real-time | M | Saved objects |
| 7 | A3 Giá bất thường / gian lận | M | `gold/a3_suspicious_trips`, ES `ml-fraud-scores` |
| 8 | A5 Ngày/giờ bất thường & sự kiện | S | `gold/a5_anomalies`, index `events` |
| 9 | A8 Hành vi tip | M | Model + kết luận |
| 10 | A9 Thu nhập tài xế | S | `gold/a9_earnings` |
| 11 | K6 Dashboard tài xế & tip | S | Saved objects |
| 12 | K7 Dashboard gian lận & bất thường | S | Saved objects |
| 13 | O7 Test end-to-end Lambda | M | `make test-lambda` |
| Cụm | M5: stream trên cụm; chạy lại O7 (M6) | | |

**TV4: Hạ tầng, crawler & Airflow**

| Thứ tự | Feature | Cỡ | Đầu ra chính |
|---|---|---|---|
| 1 | R2 Dev stack (gồm Airflow) | M | `docker/compose.dev.yaml`, `.env.example` |
| 2 | R4 CI | S | GitHub Actions |
| 3 | C0 Khung crawler (producer idempotent) | M | `src/crawlers/common/` |
| 4 | C1 Crawler REST (G1) | M | Crawler + test |
| 5 | C2 Crawler file (G2) | S | Crawler + test |
| 6 | S4 Archive raw vào bronze | S | `bronze/crawl/` |
| 7 | O2 Airflow DAGs | M | `airflow/dags/` |
| 8 | K8 Nền tảng dashboard | S | `kibana/`, `scripts/kibana_sync.py`, index `events`, `trips-sample` |
| 9 | C3 Crawler push (G3) | S | Crawler + test |
| 10 | C6 Backfill / catch-up | M | Luồng catch-up, `crawl_lag` |
| 11 | C7 Thu thập bản sửa/huỷ | M | Incremental + upsert theo version |
| 12 | K4 Dashboard crawler | S | Saved objects |
| 13 | K5 Dashboard Lambda & pipeline | S | Saved objects |
| 14 | M1 Kiểm kê máy + mạng | S | Bảng vai trò máy |
| 15 | M2 Compose cho từng vai trò | M | `docker/compose.cluster.*.yaml` |
| 16 | M9 Deploy + healthcheck | M | `scripts/deploy.sh`, `scripts/healthcheck.py` |
| 17 | D1 Script end-to-end | S | `Makefile` |
| Cụm | **Dẫn dắt M3–M7**: dựng cụm, tuning, đo đạc, chịu lỗi | | |

**TV5: Simulator & phân tích thị trường**

| Thứ tự | Feature | Cỡ | Đầu ra chính |
|---|---|---|---|
| 1 | Spec + payload mẫu G1–G4 | S | `docs/contracts/sources/`, `tests/fixtures/sources/` |
| 2 | X1 Thời tiết + ngày lễ | S | Bảng thời tiết theo giờ, lịch ngày lễ |
| 3 | X2 Zone GeoJSON | S | GeoJSON + tâm zone |
| 4 | G0 Lõi simulator (sửa/huỷ, hạn lưu, chuyến gian lận có nhãn) | M | `src/simulator/`, ground truth |
| 5 | G1 Curb REST API | M | Endpoint REST |
| 6 | G2 CMT file drop | M | Thư mục CSV.gz |
| 7 | G3 Myle/Helix push | M | Endpoint SSE |
| 8 | G4 TLC portal HTML | M | Trang HTML |
| 9 | C4 Scraper HTML | M | Crawler + test |
| 10 | E5 EDA không gian | M | `gold/eda/zone_*`, ma trận OD |
| 11 | A6 Phân cụm zone | S | `gold/a6_zone_clusters` |
| 12 | A1 Thống kê & xu hướng | M | `gold/a1_*`, ES `analytics-trend` |
| 13 | A7 Tác động chính sách (DiD) | M | `gold/a7_policy_did` |
| 14 | K1 Dashboard thị trường & chính sách | M | Saved objects |
| Cụm | M5: simulator đủ 20% | | |

**Cả nhóm**: review PR chéo; M3–M7 (do TV4 dẫn dắt); D3 demo; D2 báo cáo (mỗi người viết phần mình).

Cặp làm việc chặt:
- **TV5 (nguồn) ↔ TV4 (crawler) ↔ TV3 (adapter)** cùng dựa trên spec + fixtures của từng nguồn. TV5 viết
  luôn scraper C4 vì hiểu rõ HTML do mình sinh ra nhất.
- **TV1 (silver) ↔ TV2 (gold, ML datasets)** qua schema `trips_clean` và rulebook.
- **TV2 (A2) ↔ TV5 (A6)**: cụm zone là feature của mô hình dự báo.

Việc từng người trong mỗi giai đoạn:

| Giai đoạn | TV1 | TV2 | TV3 | TV4 | TV5 |
|---|---|---|---|---|---|
| 1. Nền tảng | **R1**, **R5**, R3, **E1**, **E6**, **DC1–DC4** | Thiết kế schema batch view + mapping ES; E4 trên mẫu | Thiết kế adapter + topic + DLQ; E3 trên mẫu | **R2**, R4, K8 (quy ước) | **Spec + fixtures G1–G4**, X1, X2 |
| 2. Nguồn + batch | **DC5**, **B1** (lịch sử), DC6, B2, E2 | **B3**, **B4**, O3, B5 | **S1** trên fixtures, E3 | **C0**, **C1**, C2, S4, O2 | **G0**, **G1**, G2, G3, E5 |
| 3. Speed, ML & dashboard | B1 ghép dữ liệu crawl, E7, K0, V2 | **V1**, **O4**, **O5**, E4, **DC7**, **A2**, **A4**, O6, K3 | **S2**, S3, C5, **K2**, A3, A5, A8, A9, K6, K7, O7 | K8 (hoàn thiện), C3, C6, C7, K4, K5, M1, M2, M9, D1 | G4, C4, A6, A1, A7, K1 |
| 4. Nhiều máy | M4: B1 full 80% + DQ gates | M4: B3/B4 full, DC7, train A2 | M5: stream trên cụm, chạy lại O7 | **M3**, M6, M7 | M5: simulator đủ 20% |
| 5. Bàn giao | Báo cáo EDA + làm sạch; L1 | Báo cáo serving + dự báo + điều phối | Báo cáo stream + bất thường + demo | Báo cáo hạ tầng + hiệu năng | Báo cáo nguồn/crawler (3V) + thị trường |

"Hợp đồng" chốt trong **1–2 ngày đầu**, để 5 người code song song mà không chờ nhau:

| Hợp đồng | Chủ sở hữu | Người dùng |
|---|---|---|
| Schema `trips_clean` + chữ ký `read_trip_file()`, `clean_trips()` (R1) | TV1 | TV2, TV3, TV5 |
| Rulebook `conf/cleaning_rules.yaml`: danh sách `dq_flags`, ý nghĩa các cột `is_valid_*` (DC1) | TV1 | TV2, TV3 |
| Tên biến `.env`, bucket/prefix MinIO, port dịch vụ (R2) | TV4 | tất cả |
| **Spec + payload mẫu từng nguồn G1–G4** | TV5 | TV4 (crawler), TV3 (adapter) |
| **Envelope raw trên Kafka + tên topic `raw.*` + DLQ** (C0) | TV4 | TV3, TV1 (archive → batch) |
| Schema các batch view `gold/*` (B3) | TV2 | TV1, TV3 (baseline S3), TV5 (A1, A6, A7) |
| Tên index + mapping Elasticsearch (V1) | TV2 | tất cả |
| Quy ước `batch_cutoff`, `lambda-state`, alias có filter, khoá cửa sổ real-time (O4) | TV2 | TV4 (O2), TV3 (S2) |
| Schema bộ dữ liệu ML `ml/*` + quy tắc chia train/validation/test (DC7) | TV2 | TV3 (A3, A8) |
| Quy ước dashboard: time field, màu, bộ lọc chung, index `events` (K8) | TV4 | tất cả |

Mỗi hợp đồng là một file trong repo (`src/taxi/schema.py`, `.env.example`, `docs/contracts/*.md`,
`tests/fixtures/sources/*`), merge vào `main` trước khi ai đó code dựa trên nó.

---

## 6. Yêu cầu phi chức năng

| Mã | Yêu cầu |
|---|---|
| N1 | **Tái lập**: toàn bộ chạy được từ repo sạch với `.env` + Docker Compose; không hard-code IP/đường dẫn |
| N2 | **Không phụ thuộc môi trường**: cùng một code chạy dev 1 máy và cụm nhiều máy, chỉ khác `.env` + compose file (mục 3.1) |
| N3 | **Idempotent / exactly-once**: chạy lại batch không nhân đôi dữ liệu; streaming có checkpoint; crawler có producer idempotent, trùng lặp còn lại khử theo `trip_uid`, và tự kéo bù khi bị gián đoạn (C6) |
| N4 | **Nhất quán batch/stream**: cùng dữ liệu đầu vào → cùng số liệu aggregate (test so sánh); truy vấn qua alias/API không đếm trùng, không hụt quanh `batch_cutoff` (O7) |
| N4b | **Phục vụ không gián đoạn**: recompute đang chạy hoặc bị lỗi không làm dashboard/API mất dữ liệu (O3) |
| N5 | **Đúng dữ liệu crawl**: sau chuẩn hoá + khử trùng, dữ liệu crawl khớp ground truth kể cả phiên bản cuối của chuyến bị sửa/huỷ (C5, C7); mọi bản ghi bị loại đều nằm trong DLQ kèm lý do; mất dữ liệu do quá hạn lưu phải được báo, không im lặng |
| N6 | **Simulator tái lập**: cùng seed + cùng cấu hình → cùng payload, cùng rác, cùng sự cố |
| N7 | **Hiệu năng**: trên dev, job chạy xong trên dữ liệu mẫu trong vài phút; trên cụm, B1 full 80% hoàn thành trong một lần chạy, stream end-to-end < 30 s ở `SIM_SPEEDUP` mặc định |
| N8 | **Kiểm thử**: unit test cho R1 (mọi phiên bản schema) và mọi quy tắc DC (mỗi cờ có test dương/âm) và S1 (fixtures mọi nguồn, mọi loại rác); test tích hợp nhỏ cho G→C→S2; CI chạy `ruff` + `pytest` |
| N10 | **Chất lượng dữ liệu có kiểm soát**: mỗi dòng bronze nằm ở đúng một nơi (silver hoặc quarantine); mọi quy tắc làm sạch có dẫn chứng EDA và có version; vi phạm DQ gate mức error thì dừng pipeline (DC6) |
| N11 | **Dữ liệu ML không rò rỉ**: chia theo thời gian, feature chỉ dùng quá khứ, cùng code sinh feature cho train và scoring real-time (DC7) |
| N9 | **Quy trình git**: branch `feat/…` + Conventional Commits + PR vào `main` (đã bật branch protection) |

---

## 7. Câu hỏi mở cần chốt

1. Giảng viên có chấp nhận nguồn dữ liệu taxi không? (không nằm trong danh sách gợi ý ở mục 3 của đề, danh
   sách chỉ mang tính tham khảo). Có chấp nhận **nguồn giả lập dựng từ dữ liệu thật** cho phần velocity
   không?
2. Deadline, tiêu chí chấm, hình thức báo cáo: chưa có trong PDF, có thể nằm trong
   `Project-registration.xlsx` (nhóm đã chốt 5 thành viên).
3. ~~Có bắt buộc HDFS/Hadoop không?~~ **Đã chốt**: dùng MinIO (S3) làm data lake, không làm phương án HDFS.
4. Có cần thêm MongoDB, hay Elasticsearch đủ cho serving layer?
5. `SIM_SPEEDUP` và mốc bắt đầu simulator khi demo (chạy hết 37 tháng ở tốc độ 60× mất khoảng 19 ngày
   thật, nên demo sẽ bắt đầu ở một mốc gần cuối hoặc tăng tốc).
6. Ý nghĩa của `request_source` (A, CC, EH…, HV…) và `VendorID` 3/4/5: chờ data dictionary mới của TLC.
7. Giai đoạn nhiều máy: dùng bao nhiêu máy, cấu hình (CPU/RAM/đĩa) từng máy, máy nào chạy dịch vụ nào, và
   có kết nối được với nhau không (Tailscale như project cũ?).
