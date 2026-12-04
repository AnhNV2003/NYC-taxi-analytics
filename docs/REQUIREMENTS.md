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
| P1 | Kiến trúc Lambda: data collection → batch layer + speed layer → serving layer → query → analytics, có *decision making feedback loop* | Kafka → (Spark batch trên MinIO) + (Spark Structured Streaming) → Elasticsearch → Spark SQL / Kibana → Spark MLlib; vòng phản hồi bằng dự báo nhu cầu đưa ngược lên dashboard điều phối |
| P2 | Dữ liệu thoả mãn tối thiểu 3V | **Volume**: 689 triệu chuyến, 9.7 GB parquet. **Velocity**: replay chuyến đi theo event-time qua Kafka. **Variety**: parquet trip + CSV zone + shapefile zone + dữ liệu thời tiết/ngày lễ (JSON/CSV) |
| P3 | Dashboard trực quan giúp hiểu tổng quan dữ liệu | Kibana: dashboard tổng quan (batch), dashboard real-time, dashboard ML |
| P4 | Phân tích: tối thiểu thống kê, khuyến khích ML/AI, giải quyết bài toán thực tế | Thống kê xu hướng (2.1), phát hiện bất thường real-time (2.2), dự báo nhu cầu/giá cước (2.3), phát hiện chuyến đi gian lận (2.4) |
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

**Hệ quả bắt buộc**:

1. Không đọc gộp cả thư mục bằng `mergeSchema`: phải đọc **từng file** rồi ép về một schema chuẩn (R1).
2. Quy tắc làm sạch phải là **một module dùng chung** cho batch và streaming, để hai layer cho cùng kết
   quả (R1, B1, S2).
3. Không xoá dữ liệu bẩn: gắn cờ chất lượng (`dq_flags`), để thống kê và phát hiện gian lận dùng được.

---

## 3. Kiến trúc mục tiêu

```mermaid
flowchart LR
    subgraph SRC[Nguồn]
        TLC[(TLC parquet<br/>2016-01 → 2026-09)]
        EXT[(Thời tiết / ngày lễ<br/>JSON, CSV)]
        ZONE[(Taxi zones<br/>CSV + shapefile)]
    end
    subgraph COL[Data collecting]
        PROD[Replay producer] --> KAFKA[[Kafka<br/>topic trips.raw]]
    end
    subgraph BATCH[Batch layer]
        BRONZE[(MinIO bronze<br/>raw parquet)] --> SILVER[(MinIO silver<br/>trips_clean)] --> GOLD[(MinIO gold<br/>batch views)]
    end
    subgraph SPEED[Speed layer]
        SSS[Spark Structured Streaming<br/>clean + window agg + anomaly]
    end
    subgraph SERVE[Serving layer]
        ES[(Elasticsearch<br/>batch_* + realtime_* + ml_*)]
    end
    subgraph ANA[Query & analytics]
        SQL[Spark SQL / notebooks]
        ML[Spark MLlib<br/>forecast + fraud]
        KIB[Kibana dashboards]
    end
    TLC -->|"≤ cutoff"| BRONZE
    TLC -->|"> cutoff (replay)"| PROD
    KAFKA --> SSS
    KAFKA -->|archive| BRONZE
    EXT --> SILVER
    ZONE --> SILVER
    GOLD --> ES
    SSS --> ES
    SILVER --> SQL
    GOLD --> ML --> ES
    ES --> KIB
    KIB -.->|decision feedback:<br/>điều phối theo dự báo| PROD
```

Quyết định thiết kế:

| Chủ đề | Quyết định |
|---|---|
| Lưu trữ batch | MinIO (S3A) theo 3 tầng `bronze/` (raw), `silver/` (trips_clean, partition `year/month`), `gold/` (batch views). MinIO thay HDFS trong sơ đồ đề bài, tương ứng "GG bucket" |
| Chia batch / speed | Mốc `BATCH_CUTOFF` (mặc định `2026-07-01`): batch xử lý 2016-01 → 2026-06; speed layer replay 2026-07 → 2026-09 qua Kafka. Batch job chạy lại thì dời cutoff (đúng tinh thần *batch recompute*) |
| Velocity | Producer đọc parquet theo `tpep_pickup_datetime`, phát lên Kafka với hệ số tăng tốc cấu hình được (ví dụ 1 giờ dữ liệu = 1 phút thật) |
| Event time | Streaming dùng `tpep_pickup_datetime` làm event time, có watermark để xử lý dữ liệu đến muộn |
| Serving | Elasticsearch: index `batch-*`, `realtime-*`, `ml-*`; alias chung để Kibana truy vấn liền mạch qua mốc cutoff |
| Định dạng message Kafka | JSON theo schema chuẩn của R1 (đơn giản, Kibana/debug dễ). Avro + Schema Registry là tuỳ chọn mở rộng |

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
| Dữ liệu | **mẫu**: 3 tháng (2026-04 → 2026-06) cho batch, 1 tuần (2026-07) cho stream | đủ 2016-01 → 2026-09 (689M chuyến) |
| Compose | `docker/compose.dev.yaml` (một lệnh `up`) | `docker/compose.cluster.node<N>.yaml` theo vai trò từng máy |
| RAM tối thiểu | ~12 GB (ES 1 GB, Kafka 0.5 GB, MinIO, Kibana, Spark driver 4 GB) | theo cấu hình cluster |

Quy tắc để dev 1 máy không "gãy" khi lên nhiều máy:

- Không hard-code `localhost`, IP, số partition, số replica: tất cả qua `.env` / tham số.
- Topic Kafka và index ES tạo bằng script (`scripts/init_kafka.sh`, `scripts/init_es.py`) đọc số
  partition/replica từ `.env`.
- Checkpoint streaming và dữ liệu luôn nằm trên MinIO (`s3a://`), không ghi đĩa local.
- Spark job không dùng `collect()`/`toPandas()` trên dữ liệu lớn, không giả định chạy trên driver.

---

## 4. Danh sách feature

Ký hiệu cỡ việc: **S** ≤ 1 ngày, **M** 2–3 ngày, **L** 4–6 ngày (một người). **CP** = nằm trên critical path.

### 4.0 Nền tảng

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| R1 | **Canonical schema + module làm sạch dùng chung** | — | M | ✅ |
| R2 | Dev stack 1 máy: `docker/compose.dev.yaml` (MinIO, Kafka, Elasticsearch, Kibana) + `.env.dev` | — | M | ✅ |
| R3 | Nạp raw vào MinIO bronze | dữ liệu đã tải | S | |
| R4 | CI: GitHub Actions chạy `ruff` + `pytest`, đặt làm required check của `main` | — | S | |
| R5 | Bộ dữ liệu mẫu dùng chung cho dev | R1 (interface) | S | ✅ |

**R1: Canonical schema + module làm sạch** (`src/taxi/schema.py`, `src/taxi/cleaning.py`)
- Schema `trips_clean` cố định: tên cột snake_case, kiểu cố định (`vendor_id int`, `passenger_count int`,
  `ratecode_id int`, tiền `double`, thời gian `timestamp`), gộp `airport_fee`/`Airport_fee`, giữ
  `cbd_congestion_fee` và `request_source` (null khi không có).
- Hàm đọc **một file** bất kỳ trong 16 phiên bản schema và trả về đúng schema chuẩn.
- Bảng mã: `payment_type` 0–6, `VendorID` 1–7 (3/4/5 = `UNDOCUMENTED_<n>`), `RatecodeID` 1–6, 99.
- Cột suy diễn: `trip_duration_min`, `pickup_date`, `pickup_hour`, `day_of_week`, `year`, `month`,
  `avg_speed_mph`.
- `dq_flags` (array/bitmask) theo bảng chất lượng mục 2: `missing_meter_data`, `non_positive_distance`,
  `negative_amount`, `zero_passengers`, `unknown_zone`, `bad_duration`, `out_of_period`, `outlier_value`.
  Cột `is_valid` = không có cờ nào trong nhóm "loại khỏi thống kê".
- **Hàm thuần trên DataFrame**, dùng được cho cả batch (`spark.read`) lẫn streaming (`readStream`).
- Tiêu chí xong: unit test cho từng phiên bản schema (lấy mẫu 1 file mỗi phiên bản) và từng cờ.

**R2: Dev stack 1 máy**
- `docker/compose.dev.yaml`: MinIO, Kafka (KRaft, 1 broker), Elasticsearch (single-node, heap 1 GB),
  Kibana; Spark chạy `local[*]` trong venv. Cấu hình qua `.env.dev` (copy thành `.env`).
- Script khởi tạo: tạo bucket MinIO, topic Kafka, index template ES (đọc partition/replica từ `.env`).
- Health check + hướng dẫn trong `docs/README.md`.
- Tiêu chí xong: trên một máy ~16 GB RAM, một lệnh `docker compose ... up` lên đủ dịch vụ; tạo được
  bucket/topic/index; mở được Kibana; một Spark job `local[*]` đọc/ghi được MinIO.

**R5: Dữ liệu mẫu**: script tạo `dataset/sample/` gồm 3 tháng (2026-04 → 2026-06, cho batch) và 1 tuần
2026-07 (cho stream), cộng thêm 1 file đại diện cho mỗi phiên bản schema (để test R1). Mọi người dev
trên mẫu này; dữ liệu đầy đủ chỉ dùng ở nhóm M.

**R3: Bronze**: dùng `upload_to_minio.py` đưa 129 file vào `s3a://taxi-data/bronze/yellow/YYYY/MM/`.

### 4.1 Batch layer

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| B1 | Job bronze → silver (`trips_clean`) | R1, R3 | M | ✅ |
| B2 | Báo cáo chất lượng dữ liệu (DQ report) | B1 | S | |
| B3 | Job silver → gold (batch views) | B1 | M | ✅ |
| B4 | Đẩy batch views lên Elasticsearch | B3, R2 | S | ✅ |
| B5 | Enrichment: join zone + thời tiết + ngày lễ | B1, X1 | S | |

**B1**: đọc từng file bronze ≤ `BATCH_CUTOFF` bằng R1, ghi `silver/trips_clean` parquet partition
`year/month`, idempotent (chạy lại ghi đè đúng partition). Tiêu chí: số dòng silver = bronze (không xoá
dòng), schema đúng 100% các tháng.

**B3: Batch views** (`gold/`), là nguồn cho dashboard và ML:

| View | Grain | Chỉ số |
|---|---|---|
| `zone_hourly_demand` | zone × giờ | số chuyến pickup/dropoff, doanh thu, quãng đường, thời lượng TB |
| `od_daily` | cặp zone đón–trả × ngày | số chuyến, giá TB |
| `daily_kpi` | ngày | chuyến, doanh thu, tip %, tỷ lệ thanh toán thẻ, tốc độ TB |
| `monthly_trend` | tháng | các KPI theo tháng 2016 → nay (COVID, phí congestion 2019, CBD 2025) |
| `zone_hour_baseline` | zone × day_of_week × hour | mean/stddev số chuyến: baseline cho phát hiện bất thường (S3) |
| `dq_monthly` | tháng × loại cờ | số dòng bị gắn cờ |

**B4**: ghi các view vào ES (connector `elasticsearch-spark` hoặc bulk API), index `batch-<view>`.

### 4.2 Speed layer

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| S1 | Kafka replay producer | R1 (schema message), R2 | M | ✅ |
| S2 | Streaming job: Kafka → clean → window aggregate → ES | S1, R1 | L | ✅ |
| S3 | Phát hiện bất thường real-time | S2, B3 (`zone_hour_baseline`) | M | |
| S4 | Lưu trữ stream vào bronze (archive) | S1 | S | |

**S1**: đọc parquet > cutoff, sắp theo `tpep_pickup_datetime`, phát JSON lên `trips.raw` (key =
`PULocationID`); tham số `--speedup`, `--start`, `--end`; giả lập dữ liệu đến muộn/trùng lặp có kiểm soát
để test watermark.

**S2**: `readStream` Kafka → parse → **cùng hàm làm sạch R1** → aggregate cửa sổ 5 phút (tumbling) và
1 giờ (sliding 15 phút) theo zone → ghi ES `realtime-zone-demand` (upsert theo `zone + window`), có
checkpoint trên MinIO. Tiêu chí: độ trễ end-to-end < 30 giây ở hệ số replay mặc định; kết quả một cửa sổ
khớp với batch khi chạy lại cùng dữ liệu.

**S3**: so sánh số chuyến cửa sổ hiện tại với baseline zone × thứ × giờ (z-score); cảnh báo zone tăng/giảm
đột biến → index `realtime-alerts`. Kèm cảnh báo chuyến bất thường theo luật (giá/quãng đường/tốc độ
phi lý).

### 4.3 Serving & query

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| V1 | Thiết kế index ES + alias hợp nhất batch/real-time | B4, S2 | S | ✅ |
| V2 | Spark SQL / notebook truy vấn ad-hoc trên silver/gold | B1 | S | |

**V1**: mapping cố định (không dynamic mapping), alias `zone-demand` trỏ cả `batch-zone_hourly_demand` lẫn
`realtime-zone-demand`; quy ước trường thời gian chung để Kibana vẽ liền mạch qua cutoff.

### 4.4 Analytics & ML

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| A1 | Phân tích thống kê & xu hướng (bài toán 2.1) | B3 | M | |
| A2 | Dự báo nhu cầu theo zone × giờ (bài toán 2.3) | B3, B5 | L | ✅* |
| A3 | Phát hiện chuyến gian lận / lỗi đồng hồ (bài toán 2.4) | B1 | M | |
| A4 | Feedback loop: dự báo → ES → dashboard điều phối | A2, V1 | S | ✅* |

\* thuộc critical path của **phần ML**, chạy song song với chuỗi streaming (mục 5).

- **A1**: xu hướng 2016 → nay (sụt giảm do ride-hailing, COVID 2020, hồi phục), mùa vụ theo giờ/thứ/tháng,
  top zone/route, tip theo hình thức thanh toán, tác động phụ phí congestion (2019) và CBD (2025). Kết
  quả: notebook + các chỉ số đưa lên dashboard.
- **A2**: Spark MLlib (GBTRegressor hoặc RandomForest) dự báo số chuyến zone × giờ tiếp theo; feature:
  giờ, thứ, ngày lễ, thời tiết, lag 1h/24h/168h. Chia train/test theo thời gian; so sánh với baseline
  "cùng giờ tuần trước" bằng MAE/RMSE. Ghi dự báo vào `ml-demand-forecast`.
- **A3**: luật nghiệp vụ (từ `dq_flags`) + mô hình không giám sát (KMeans/khoảng cách tới tâm cụm trên
  giá/quãng đường/thời lượng/tốc độ) để chấm điểm bất thường; đánh giá trên mẫu gán nhãn tay.
- **A4**: dashboard "điều phối": zone sắp thiếu xe = dự báo cao nhưng hiện tại thấp. Đây là *decision
  making feedback loop* của đề bài.

### 4.5 Variety & dữ liệu ngoài

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| X1 | Thời tiết theo giờ NYC 2016 → nay + lịch ngày lễ US | — | S | |
| X2 | Taxi zone shapefile → GeoJSON cho bản đồ Kibana | — | S | |

### 4.6 Dashboard (Kibana)

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| K1 | Dashboard tổng quan (batch) | B4, X2 | M | |
| K2 | Dashboard real-time | S2, S3, V1 | M | ✅ |
| K3 | Dashboard ML / điều phối | A2, A3, A4 | S | |

- **K1**: KPI tổng, xu hướng theo tháng/năm, heatmap giờ × thứ, bản đồ zone, top route, phân bố thanh
  toán/tip, chất lượng dữ liệu.
- **K2**: số chuyến theo zone mỗi 5 phút (bản đồ + line), cảnh báo bất thường, độ trễ pipeline.
- **K3**: dự báo vs thực tế, zone cần điều phối, chuyến nghi gian lận.
- Mockup layout làm sớm với dữ liệu mẫu (song song), nối dữ liệu thật khi B4/S2 xong.

### 4.7 Bàn giao

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| D1 | Script chạy end-to-end (`make up`, `make batch`, `make stream`), cho cả dev và cluster | R2, M2 | S | |
| D2 | Báo cáo + slide: kiến trúc, 3V, kết quả phân tích/ML, số liệu hiệu năng trên cụm | A1–A4, K1–K3, M6 | M | ✅ |
| D3 | Kịch bản demo trên cụm nhiều máy (replay stream live, dashboard cập nhật, tắt 1 node) | K2, K3, M6, M7 | S | ✅ |

### 4.8 Triển khai nhiều máy (giai đoạn cuối)

Chỉ bắt đầu khi các feature đã chạy đúng trên 1 máy (cột "Phụ thuộc" = **F** nghĩa là *feature freeze*:
B1–B4, S1–S3, V1, A2, K1–K3 xong trên dev). Phần chuẩn bị (compose file, script) làm sớm, song song.

| ID | Feature | Phụ thuộc | Cỡ | CP |
|---|---|---|---|---|
| M1 | Kiểm kê máy + mạng: danh sách máy, IP Tailscale, phân vai trò, mở port, đồng bộ giờ | — (làm sớm) | S | |
| M2 | Compose + `.env` cho từng vai trò máy (`compose.cluster.node<N>.yaml`), cấu hình 3 broker Kafka, ES cluster, MinIO distributed, Spark workers | R2 (làm sớm) | M | |
| M3 | Dựng cụm thật: Spark master + workers, MinIO distributed, Kafka 3 broker, ES cluster, Kibana | F, M1, M2 | M | ✅ |
| M4 | Chạy dữ liệu đầy đủ: upload 129 file, B1 → B4 trên 689M dòng, huấn luyện A2 trên full data | M3 | M | ✅ |
| M5 | Stream trên cụm: replay 2026-07 → 2026-09 qua Kafka 3 broker, S2/S3 chạy trên Spark cluster | M3 | S | ✅ |
| M6 | Tuning + đo đạc: partition, memory, shuffle; số liệu thời gian chạy batch, độ trễ stream, throughput | M4, M5 | M | ✅ |
| M7 | Kịch bản chịu lỗi cho demo: tắt 1 broker / 1 worker / 1 node ES mà pipeline vẫn chạy | M5 | S | |

### 4.9 Dọn code legacy (không chặn việc khác)

| ID | Feature | Ghi chú |
|---|---|---|
| L1 | Chuyển code benchmark (format/partition/bucketing) và notebook cũ sang `legacy/` hoặc xoá | Làm sau khi R1/B1 thay thế `trajectory_utils.py` |

---

## 5. Thứ tự thực hiện

### 5.1 Đồ thị phụ thuộc

```mermaid
flowchart LR
    R1[R1 Schema + cleaning]:::cp --> B1[B1 Bronze→Silver]:::cp
    R3[R3 Bronze] --> B1
    B1 --> B3[B3 Batch views]:::cp --> B4[B4 Views→ES]:::cp --> V1[V1 Serving alias]:::cp
    R2[R2 Kafka/ES/Kibana]:::cp --> S1[S1 Replay producer]:::cp --> S2[S2 Streaming job]:::cp --> V1
    R1 --> S1
    R1 --> S2
    R2 --> B4
    V1 --> K2[K2 Real-time dashboard]:::cp --> F{{Feature freeze<br/>chạy đúng trên 1 máy}}:::cp
    F --> M3[M3 Dựng cụm nhiều máy]:::cp --> M4[M4 Full data batch]:::cp --> M6[M6 Tuning + đo đạc]:::cp
    M3 --> M5[M5 Stream trên cụm]:::cp --> M6
    M6 --> D3[D3 Demo]:::cp --> D2[D2 Report]:::cp
    M1[M1 Máy + mạng] --> M3
    M2[M2 Compose cluster] --> M3
    R2 --> M2
    M5 --> M7[M7 Chịu lỗi] --> D3
    R1 --> R5[R5 Sample data]:::cp --> B1
    R5 --> S1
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
    K1 --> F
    K3 --> F
    S1 --> S4[S4 Archive]
    classDef cp fill:#ffd6d6,stroke:#c00,stroke-width:2px
```

Ô viền đỏ = critical path.

### 5.2 Critical path: làm nhanh nhất có thể

Hai chuỗi tuần tự hội tụ tại **V1** (serving) → dashboard real-time → *feature freeze* (mọi thứ chạy đúng
trên 1 máy) → triển khai nhiều máy → demo:

```
Chuỗi batch :  R1 ─► R5 ─► B1 ─► B3 ─► B4 ─┐
                                            ├─► V1 ─► K2 ─► [FREEZE] ─► M3 ─► M4/M5 ─► M6 ─► D3 ─► D2
Chuỗi stream:  R2 ─► S1 ─► S2 ─────────────┘
```

**Giai đoạn nhiều máy (M3 → M6) là phần cuối của critical path, không nén được nhiều**: cần cả nhóm có mặt
cùng lúc, cần máy thật và mạng ổn định. Vì vậy phải **đạt feature freeze càng sớm càng tốt** và chuẩn bị
M1, M2 từ trước (song song), để khi freeze chỉ còn việc dựng và chạy.

| Thứ tự | Việc | Vì sao phải nhanh |
|---|---|---|
| 1 | **R1** schema + cleaning | Mọi thứ (B1, S1, S2) đều dùng; làm sai thì batch và stream lệch nhau |
| 2 | **R2** hạ tầng Kafka/ES/Kibana | Chặn toàn bộ chuỗi stream và serving; làm **song song với R1** |
| 3 | **B1** silver | Job nặng nhất (689M dòng); xong mới có dữ liệu sạch cho mọi phân tích |
| 4 | **S1 → S2** | Phần khó và rủi ro nhất (streaming, watermark, checkpoint) |
| 5 | **B3 → B4** | Batch views là nguồn của dashboard, baseline anomaly và ML |
| 6 | **V1 → K2** | Ghép hai layer; đây là phần chứng minh "Lambda" |
| 7 | **M3 → M4/M5 → M6 → D3** | Chạy thật trên nhiều máy với dữ liệu đầy đủ; số liệu hiệu năng cho báo cáo |

Mẹo rút ngắn critical path:
- Chốt **interface của R1 trước** (tên cột, kiểu, chữ ký hàm) trong 1 ngày đầu để S1/S2 code song song
  với phần cài đặt bên trong R1.
- B1 chạy thử trên 1 năm (ví dụ 2025) trước, mở khoá B3/A1 sớm, rồi mới chạy full 2016 → nay.
- S2 phát triển với producer ghi vài nghìn dòng mẫu, không chờ S1 hoàn chỉnh.

### 5.3 Việc song song (không chặn critical path)

| Track | Việc | Bắt đầu được khi |
|---|---|---|
| Hạ tầng/DevOps | R2, R4, D1 | ngay |
| Dữ liệu ngoài | X1, X2 | ngay |
| Chất lượng dữ liệu | B2 | B1 xong (hoặc có 1 năm silver) |
| Phân tích | A1, V2 | B3 / B1 có dữ liệu 1 năm |
| ML | B5 → A2 → A4, A3 | B1 + X1; A2 cần B3 |
| Dashboard | Mockup K1/K2/K3 | ngay (dữ liệu mẫu); nối thật khi B4/S2 xong |
| Stream phụ | S3, S4 | S2 / S1 |
| Dọn dẹp | L1 | sau B1 |
| Chuẩn bị đa máy | M1, M2, D1 | sau R2 (song song suốt giai đoạn dev) |

### 5.4 Lộ trình gợi ý theo giai đoạn

| Giai đoạn | Mục tiêu | Critical path | Song song |
|---|---|---|---|
| 1. Nền tảng | Có schema chuẩn, hạ tầng, bronze | R1, R2 | R3, R4, X1, X2, mockup dashboard |
| 2. Hai layer chạy độc lập | Silver + gold có dữ liệu; stream chạy end-to-end vào ES | B1, S1, S2, B3, B4 | B2, A1, V2, A3 |
| 3. Hợp nhất & ML | Serving liền mạch, anomaly, dự báo | V1, K2 | S3, B5, A2, A4, K1, K3 |
| 4. Triển khai nhiều máy | Chạy toàn bộ trên cụm với dữ liệu đầy đủ | M3, M4, M5, M6 | M7, D1 |
| 5. Bàn giao | Demo + báo cáo | D3, D2 | L1 |

Giai đoạn 1–3 chạy **hoàn toàn trên máy của từng người** (dev stack R2 + dữ liệu mẫu R5).

### 5.5 Phân công 5 người

| Người | Vai trò | Việc (theo thứ tự) | Critical path |
|---|---|---|---|
| **TV1** | Batch lead | R1 → R5 → B1 → B2 → V2 → L1 | ✅ R1, R5, B1 |
| **TV2** | Batch views & serving | R3 → B3 → B4 → V1 → K1 | ✅ B3, B4, V1 |
| **TV3** | Streaming | S1 → S2 → S3 → S4 → K2 | ✅ S1, S2, K2 |
| **TV4** | Hạ tầng & DevOps | R2 → R4 → X2 → M1 → M2 → D1 → **dẫn dắt M3–M7** | ✅ R2, M3 → M6 |
| **TV5** | Analytics & ML | X1 → B5 → A1 → A3 → A2 → A4 → K3 | (nhánh ML, không chặn ai) |
| Cả nhóm | | Review PR chéo; D3 demo; D2 báo cáo (mỗi người viết phần mình) | ✅ D3, D2 |

Việc từng người trong mỗi giai đoạn:

| Giai đoạn | TV1 (batch) | TV2 (views/serving) | TV3 (stream) | TV4 (hạ tầng) | TV5 (ML) |
|---|---|---|---|---|---|
| 1. Nền tảng | **R1** (chốt interface ngày 1), **R5** | R3; thiết kế schema các batch view + mapping ES | thiết kế message Kafka + topic; S1 trên dữ liệu mẫu | **R2**, R4 | X1, X2 (chuyển cho TV2/TV4) |
| 2. Hai layer | **B1** (mẫu → 1 năm) | **B3**, **B4** trên silver mẫu | **S2** | hỗ trợ R2 cho cả nhóm; M1 | A1 trên gold mẫu; A3 |
| 3. Hợp nhất & ML | B2, V2 | **V1**, K1 | S3, S4, **K2** | M2 (compose cluster), D1 | B5, A2, A4, K3 |
| 4. Nhiều máy | M4: chạy B1 full data | M4: B3/B4 full data, re-index ES | M5: stream trên cụm | **M3**, M6, M7 | M4: train A2 full data |
| 5. Bàn giao | báo cáo batch | báo cáo serving/dashboard | báo cáo stream + demo live | báo cáo hạ tầng + hiệu năng | báo cáo phân tích/ML |

"Hợp đồng" phải chốt trong **ngày đầu**, để 5 người code song song mà không chờ nhau:

| Hợp đồng | Chủ sở hữu | Người dùng |
|---|---|---|
| Schema `trips_clean` + chữ ký hàm `read_trip_file()`, `clean_trips()` (R1) | TV1 | TV2, TV3, TV5 |
| Tên biến `.env`, tên bucket/prefix MinIO, port dịch vụ (R2) | TV4 | tất cả |
| Topic Kafka + JSON schema message (S1) | TV3 | TV4 (script tạo topic), TV2 (mapping index real-time) |
| Schema các batch view `gold/*` (B3) | TV2 | TV5, TV3 (baseline cho S3) |
| Tên index + mapping Elasticsearch (V1) | TV2 | TV3, TV5, TV4 (Kibana) |

Mỗi hợp đồng là một file trong repo (`src/taxi/schema.py`, `.env.example`, `docs/contracts/*.md`),
merge vào `main` trước khi ai đó code dựa trên nó.

---

## 6. Yêu cầu phi chức năng

| Mã | Yêu cầu |
|---|---|
| N1 | **Tái lập**: toàn bộ chạy được từ repo sạch với `.env` + Docker Compose; không hard-code IP/đường dẫn |
| N1b | **Không phụ thuộc môi trường**: cùng một code chạy dev 1 máy và cụm nhiều máy, chỉ khác `.env` + compose file (mục 3.1) |
| N2 | **Idempotent**: chạy lại batch job không nhân đôi dữ liệu; streaming có checkpoint, restart không mất/trùng cửa sổ |
| N3 | **Nhất quán batch/stream**: cùng dữ liệu đầu vào → cùng số liệu aggregate (test so sánh) |
| N4 | **Hiệu năng**: trên dev, mọi job chạy xong trên dữ liệu mẫu trong vài phút; trên cụm, B1 full 689M dòng hoàn thành trong một lần chạy, stream end-to-end < 30 s |
| N5 | **Kiểm thử**: unit test cho R1 (mọi phiên bản schema, mọi cờ DQ), test tích hợp nhỏ cho B1/S2; CI chạy `ruff` + `pytest` |
| N6 | **Quy trình git**: branch `feat/…` + Conventional Commits + PR vào `main` (đã bật branch protection) |

---

## 7. Câu hỏi mở cần chốt

1. Giảng viên có chấp nhận nguồn dữ liệu taxi không? (không nằm trong danh sách gợi ý ở mục 3 của đề, danh
   sách chỉ mang tính tham khảo).
2. Deadline, tiêu chí chấm, hình thức báo cáo: chưa có trong PDF, có thể nằm trong
   `Project-registration.xlsx` (nhóm đã chốt 5 thành viên).
3. Có bắt buộc HDFS/Hadoop như sơ đồ đề bài không, hay MinIO (S3) được chấp nhận thay thế?
4. Có cần thêm MongoDB, hay Elasticsearch đủ cho serving layer?
5. `BATCH_CUTOFF` và hệ số replay dùng khi demo.
6. Ý nghĩa của `request_source` (A, CC, EH…, HV…) và `VendorID` 3/4/5: chờ data dictionary mới của TLC.
7. Giai đoạn nhiều máy: dùng bao nhiêu máy, cấu hình (CPU/RAM/đĩa) từng máy, máy nào chạy dịch vụ nào, và
   có kết nối được với nhau không (Tailscale như project cũ?).
