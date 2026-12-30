# Báo cáo (D2, bản nháp): Kiến trúc Lambda cho dữ liệu NYC Yellow Taxi

Nguồn số liệu: `docs/REQUIREMENTS.md`, `docs/DATA_INSIGHTS.md`, `docs/A2_EXPERIMENTS.md` và các alias ES
`analytics-trend`, `analytics-policy`, `analytics-earnings`, `events` trên stack dev (đọc ngày
2026-12-15). Số đo trên cụm 3 máy ảo (mục 10) lấy ngày 2026-12-17.

## 1. Bài toán và giá trị nghiệp vụ

Một hãng điều phối taxi cần (1) theo dõi nhu cầu theo zone × giờ gần thời gian thực, (2) dự báo nhu cầu
1–3 giờ tới để điều xe trống đến đúng chỗ, (3) hiểu xu hướng thị trường, tác động chính sách giá và thu
nhập tài xế. Người dùng: điều phối viên (K2, K3), quản lý (K1), tài xế (K6), kiểm soát (K7), kỹ sư dữ
liệu (K0, K4, K5). Vòng phản hồi quyết định: dự báo → khuyến nghị điều xe → chấm điểm theo thực tế →
retrain (O6).

## 2. Dữ liệu và 3V

- Nguồn: NYC TLC yellow taxi, 2016-01 → 2026-09, 129 file parquet, **689,093,408 chuyến**, 9.7 GB.
- **Volume**: chia theo thời gian tại `SIM_START = 2023-09-01`: lịch sử 2016-01 → 2023-08 có
  552,536,398 chuyến (80.18%) nạp vào batch layer; 2023-09 → 2026-09 có 136,557,010 chuyến (19.82%) phát
  lại thành nguồn sống.
- **Velocity**: đồng hồ ảo `SIM_SPEEDUP=60` khi đo, 40 khi demo (ở 60×: 1 giờ dữ liệu = 1 phút thật, ≈ 84 chuyến/giây); trung
  bình 5,056 chuyến/giờ dữ liệu. Nguồn chỉ công bố bản ghi có `available_at ≤ giờ ảo`.
- **Variety**: 4 nguồn, mỗi nguồn một giao thức và cấu trúc:

| Nguồn | Dữ liệu | Giao thức / định dạng |
|---|---|---|
| G1 Curb | VendorID 2 (78.15%) | REST, API key, cursor; JSON lồng nhau, tiền theo cent, đổi schema `v3` từ 2025-01-05 |
| G2 CMT | VendorID 1 (21.09%) | File drop CSV.gz mỗi 15 phút ảo, km, `MM/DD/YYYY hh:mm AM`, file nộp lại |
| G3 Myle/Helix | VendorID 6 + 7 (0.77%) | SSE, XML + JSON lines, event rác, replay 1 giờ ảo |
| G4 TLC portal | Tổng hợp zone × giờ | HTML nhiều trang, đổi layout giữa chừng |

  Mỗi nguồn có trường rác, trùng ~1%, trễ ~2%, hỏng ~0.1%, bản sửa ~3%, huỷ ~0.5%, kèm ground truth để
  đối soát (C5). Ngoài ra: 16 phiên bản schema trong parquet (19/20/21 cột), zone CSV + shapefile, thời
  tiết, ngày lễ.

## 3. Kiến trúc Lambda

```mermaid
flowchart LR
    TLC80[(Parquet lịch sử 80%)] --> BRONZE
    subgraph SRC[Nguồn giả lập 20%]
        G1[G1 REST] & G2[G2 CSV] & G3[G3 SSE] & G4[G4 HTML]
    end
    G1 & G2 & G3 & G4 --> CR[Crawler] --> K[[Kafka raw.*<br/>3 broker, RF 3]]
    K -->|archive| BRONZE
    subgraph BATCH[Batch layer: Spark trên Silo]
        BRONZE[(bronze)] --> SILVER[(silver)] --> GOLD[(gold)]
    end
    K --> SS[Speed layer<br/>Spark Structured Streaming]
    GOLD -->|batch-*| ES[(Elasticsearch<br/>3 node)]
    SS -->|realtime-*| ES
    GOLD --> ML[ML A2 dự báo] -->|ml-*| ES
    AF{{Airflow<br/>lambda_recompute, ml_forecast,<br/>ml_retrain, maintenance}} -.-> BATCH
    AF -.->|đổi alias theo batch_cutoff| ES
    ES --> API[Query API<br/>batch &lt; cutoff + realtime ≥ cutoff]
    ES --> KIB[Kibana K0–K8]
    KIB -.->|điều xe theo dự báo| ML
```

Quyết định chính: bronze bất biến, chỉ ghi thêm; batch tính lại toàn bộ theo `batch_cutoff`, speed chỉ
bù phần sau cutoff; alias hợp nhất lọc theo cutoff nên không đếm trùng; một module làm sạch dùng chung
cho batch và streaming. Công nghệ: Silo (S3, thay HDFS), Kafka 4.4.0 KRaft, Spark 4.3.0, ES/Kibana
9.5.7, Airflow 3.4.0.

## 4. EDA và làm sạch

Chi tiết: `docs/DATA_INSIGHTS.md` mục 7 (E7, chạy trên đủ 689,093,408 dòng).

- Ngưỡng nghiệp vụ thay IQR: mỗi quy tắc gắn cờ ~1% (ví dụ `bad_distance` 0–100 dặm: 1.21%), còn IQR
  sẽ loại 5–12% (`conf/cleaning_rules.yaml`). Không xoá dữ liệu bẩn, gắn cờ `dq_flags`.
- Mô hình giá ratecode 1 sau tăng cước 2022-12: $2.40 + $2.61/dặm + $0.50/phút, R² = 0.989 → cờ
  `fare_residual_outlier`.
- Gãy cấu trúc: COVID (2020-03-22) chuyến/ngày −95.0%; tăng cước 2022-12-19 fare +33.4% → ML chỉ học
  từ sau 2022-12.
- Lệch 80/20: PSI cao ở cột tiền (`improvement_surcharge` 9.75), thấp ở cột hành vi
  (`trip_distance` 0.05) → model nhu cầu chuyển được sang 20%.
- Chất lượng: `payment_type = 0` tăng từ 0.5% (2019) lên 26.6% (2026) → DC6 đặt `missing_meter_data`
  warn 30% / error 40%; ngưỡng riêng cho nguồn `mh`.
- DC6: cổng DQ trong DAG; lần thử lỗi, B4 dừng ở bước kiểm đếm và giữ alias cũ (`DATA_INSIGHTS.md`).

## 5. Batch, speed, serving

- **Batch**: B1 (bronze → silver, đọc từng file, ép schema chuẩn), B3 (gold views), B4 (xuất ES, đổi
  alias nguyên khối). Tháng 08/2023: 2,824,209 dòng bronze → 2,824,202 silver + 7 quarantine; 9 view
  gold khớp từng dòng giữa local và Airflow trên Spark Standalone. B3 toàn bộ silver lịch sử:
  36,841,949 dòng.
- **Speed**: adapter theo nguồn → làm sạch chung → window zone × giờ → ES `realtime-*`; S3 phát hiện bất
  thường. Độ trễ tới ES trên dev: P50 2.6 s, P95 5.1 s.
- **Serving**: alias `zone-demand` = `batch-zone_hourly_demand` + `realtime-zone-demand` theo cutoff;
  Query API `/demand`, `/kpi`, `/forecast`, `/dispatch`, `/lambda/state`. Kiểm chứng: 3 lần recompute
  với cutoff lùi dần, API và alias khớp 313 ô zone–giờ quanh mốc; `make test-lambda` khớp 1,048 ô.
- **Đối soát C5** (dev, 00:00–04:00 ngày 01/09/2023): 4,562 chuyến Curb, 1,267 CMT, 1 Myle/Helix, 316 ô
  portal; 0 thiếu, 0 thừa mỗi nguồn; 4 chuyến Curb vào DLQ đúng dự kiến.

## 6. Machine learning (A2 dự báo nhu cầu, A4 điều xe)

Chi tiết: `docs/A2_EXPERIMENTS.md`. Train 12/2021–11/2022, chọn cấu hình 12/2022–05/2023, holdout
06–08/2023, test replay từ 01/09/2023. Thước đo WAPE theo zone × giờ.

| Horizon | Holdout 06–08/2023 (LightGBM phục vụ) | Trung bình 4 tuần | Test replay ground truth (bản khóa) |
|---|---:|---:|---:|
| h+1 | **13.96%** | 18.59% | 14.97% (baseline 25.05%) |
| h+2 | **14.32%** | 18.59% | 16.02% |
| h+3 | **14.49%** | 18.58% | 16.55% |

- Spark MLlib GBT đạt 18.27% (baseline 18.59%); LightGBM phục vụ vì thấp hơn ~4.3 điểm và train ~15
  phút trên 1 máy (khác đặc tả GBTRegressor).
- Mục tiêu đề ra WAPE ≤ 10% chưa đạt.
- Trên nhãn crawler, khoảng 01–03/09 (240,074 chuyến crawler vs 240,042 ground truth): WAPE 15.04% /
  15.49% / 16.04% so với 20.33% của baseline. Cả tuần, crawler chỉ có 54.2% số chuyến nên WAPE ~91%:
  chất lượng nhãn phụ thuộc độ phủ crawler.
- O8 trên dev: 789 dự báo mỗi giờ phát; giờ 11:00 ảo 02/09/2023 WAPE 17.38% (h+1), precision@10 = 0.9
  cho Top 10 điều xe (A4).
- O6: theo dõi WAPE theo giờ thay vì phân phối tiền (do PSI cột tiền cao); DAG `ml_retrain`.

## 7. Phân tích

**A1 xu hướng thị trường** (alias `analytics-trend`, phần lịch sử 2016–2023-08): số chuyến/năm
131.0M (2016) → 84.3M (2019) → 24.4M (2020) → 39.2M (2022); giá trung bình/chuyến (`avg_total`) $16.24
(2016) → $21.60 (2022) → $28.55 (2023, 8 tháng). Manhattan chiếm 90.5% lượt đón, sân bay 5.5%. Độ tập
trung cao: Gini 0.82–0.86, 10 zone đông nhất chiếm 33–39% chuyến (E7).

**A5 ngày/giờ bất thường** (alias `events`): 449,823 sự kiện |z| ≥ 3 so với cùng khung giờ 8 tuần trước
(419,871 theo giờ, 29,952 theo ngày). Ở mức ngày–zone: 23,918 chưa giải thích, 3,192 thời tiết xấu,
còn lại trùng ngày lễ (Thanksgiving 598, Christmas 400, …). Mức toàn thành phố (E7): 274 ngày bất
thường = 47 ngày lễ + 35 ngày mưa ≥ 20 mm/tuyết + 192 chưa giải thích.

**A7 tác động chính sách (DiD)** (alias `analytics-policy`), phụ phí tắc nghẽn 2019-02-01, nhóm xử lý
chuyến đón và trả trong Manhattan, đối chứng chuyến đón và trả ngoài Manhattan, ±26 tuần:

| Chỉ số | Tác động | KTC 95% (DiD) | p | Xu hướng song song |
|---|---:|---|---:|---|
| Số chuyến (log) | −10.76% | −0.177 … −0.050 | 0.0004 | đạt |
| Giá trung bình | −10.25% ($−1.02) | $−1.36 … $−0.67 | < 0.001 | đạt |
| Tốc độ | +4.1% | không có ý nghĩa | 0.22 | đạt |

Phí CBD 2025-01-05: `insufficient_data` (silver hiện chỉ có phần lịch sử đến 2023-08); cần chạy lại sau
khi batch gộp dữ liệu crawl.

**A9 thu nhập tài xế** (alias `analytics-earnings`, 2023-07-07 → 2023-09-01, bootstrap): 9,204 ô zone ×
giờ × loại ngày, 3,549 ô đủ tin cậy. $/phút có khách: trung vị $1.43, p10 $1.20, p90 $1.89. Ví dụ ô ổn
định nhất: JFK Airport, 5h cuối tuần, $2.74/phút (KTC $2.66–2.81, 980 chuyến).

## 8. Dashboards

Dashboard-as-code (`scripts/kibana_sync.py`). Ảnh: `docs/figures/dashboards/`.

| Mã | Nội dung | Ảnh |
|---|---|---|
| K0 | Tổng quan dữ liệu & 3V | `k0.png` |
| K1 | Thị trường & chính sách (A1) | `k1.png` |
| K2 | Real-time nhu cầu hiện tại | `k2.png` |
| K3 | Điều phối & dự báo (A2, A4, O6) | `k3.png` |
| K4 | Crawler & nguồn dữ liệu (C5) | `k4.png` |
| K5 | Lambda & pipeline | `k5.png` |
| K6 | Tài xế & tip (A9) | `k6.png` |
| K7 | Gian lận & bất thường (A5) | `k7.png` |
| K8 | Nền tảng dashboard | `k8.png` |

## 9. Vận hành

- Airflow: `lambda_recompute` (mỗi ngày ảo: B1 → B3 → B4 → đổi alias + dọn realtime), `ml_forecast`
  (mỗi giờ ảo), `ml_retrain` (trigger tay hoặc từ `ml_forecast` khi O6 vượt ngưỡng), `maintenance`.
- `scripts/healthcheck.py`: Kafka ISR, ES, Silo, Spark workers, Airflow, đồng hồ simulator, crawler,
  stream, forecast, `lambda-state`.
- `conf/cluster.yaml` (cụm tĩnh 3 VM), `scripts/cluster.sh render|push|up|down|status`, `scripts/deploy.sh up|down|status <vai-trò>`; web console (tổng quan, bật/tắt vai trò qua SSH).
  Kế hoạch 3 máy: `docs/CLUSTER_PLAN.md`; kịch bản demo: `docs/DEMO.md`.

## 10. Hiệu năng trên cụm 3 máy

Đã có (thử 2 máy): B3 toàn bộ silver lịch sử 208 s local 4 core vs 366 s Spark Standalone 2+4 core qua
tunnel; đọc 1 file tháng 2,824,209 dòng 4.91 s (1 worker) vs 5.27 s (2 worker). Chưa xác lập cải thiện
trên toàn bộ dữ liệu.

| Chỉ số | Giá trị |
|---|---|
| Thời gian nạp 80% lịch sử (B1, 552M chuyến) | Chưa đo trên cụm: silver lịch sử dùng lại bản đã nạp trước đó |
| Thời gian `lambda_recompute` (B1 → B4) | ≈ 20 phút: B1 55 s (chỉ phần mới), DC6 42 s, B3 4 phút 48 s, B4 13 phút 21 s (index chưa có replica lúc đo). Cộng các bước chạy thành công, không tính lần B4 đầu bị lỗi và Airflow chạy lại |
| Độ trễ stream P50 / P95 | 4,71 s / 30,78 s, tối đa 140,8 s (684.838 chuyến, 923 micro-batch, 60×); lúc không chạy chung với batch P95 khoảng 6–8 s |
| Throughput crawler (chuyến/giây) theo nguồn | Curb ≈ 43, CMT ≈ 14, Myle/Helix ≈ 0,02 (trung bình 3,2 giờ chạy ở 60×; do tốc độ phát của nguồn quyết định, không phải mức trần) |
| `SIM_SPEEDUP` tối đa mà crawler/stream theo kịp | Chưa tìm mức trần; theo kịp ở 60× |
| O7 `make test-lambda` trên cụm | Chưa chạy trên cụm. Đã kiểm trên cụm: 348.324 chuyến active từ 05 đến 07/09/2023 bằng tổng cửa sổ 1 giờ của speed layer |
| Tắt rồi bật lại 1 node ES | ES chuyển `yellow`, số bản ghi không đổi, API và Kibana vẫn trả 200; về `green` sau 32 s kể từ lệnh bật |
| Tắt 1 broker Kafka khi đang ghi 600 bản ghi `acks=all` | Đọc lại đủ 600, không trùng; ISR đủ lại sau 21 s kể từ lệnh bật |
| Dừng 1 Spark worker giữa job 72 task | Job vẫn xong đủ 72 task trên cụm |
| C5 đối soát tuần dev (thiếu / thừa) | 0 / 0 ở cả 4 nguồn: Curb 503.530, CMT 166.887, Myle/Helix 250 chuyến, portal 17.206 ô. Bản ghi hỏng cài sẵn nằm ở DLQ (Curb 516, CMT 174). 1 chuyến Myle/Helix chưa nhận bản sửa cuối. Đo trước các thử nghiệm tắt máy ở trên |
| RAM mỗi máy | node1 6,1/8,7 GB; node2 4,5/7,7 GB; node3 4,3/7,7 GB (`free -m`, đủ dịch vụ, không có job batch) |

Ba máy ảo chạy chung một máy vật lý (16 nhân, 30 GB RAM), nên các số này chưa cho thấy mức tăng tốc khi
thêm máy thật.

## 11. Hạn chế và hướng phát triển

- WAPE A2 ~14% chưa đạt mục tiêu 10%; dùng LightGBM thay Spark MLlib GBT.
- Silo chạy 1 node (singleton), là điểm lỗi đơn; Airflow, Kibana, serving cũng singleton.
- Cụm tĩnh 3 máy (`conf/cluster.yaml`): đổi số máy Kafka phải dựng lại quorum KRaft bằng tay.
- A7 chưa có kết quả cho phí CBD 2025; A3 (gian lận) tuỳ chọn chưa làm.
- Crawler chạy cả 4 nguồn trong 1 container; G3 chỉ replay 1 giờ ảo nên crawler chết > 1 phút thật ở
  60× sẽ mất dữ liệu.
- Hướng phát triển: Silo phân tán, đủ RAM để retrain tự động theo drift ngay trên cụm, tách crawler theo nguồn, bật security ES.

## 12. Đối chiếu nội dung môn học

Mục này nối từng chủ đề của môn học với chỗ dự án thể hiện nó trong code. Chỗ nào làm khác bài giảng thì nêu lý do.

**CAP và NoSQL (bài 4.1, 4.2, 4.3).**
- Elasticsearch đóng vai trò document store. Cụm có 3 node và mỗi index có 1 replica (`conf/cluster.yaml`). Khi mất 1 node, cụm chuyển sang trạng thái `yellow` nhưng vẫn đọc và ghi được, nên ES nghiêng về **AP**.
- Kafka thì ngược lại, chọn **C**. Producer dùng `acks=all` (`src/crawler/base.py`) và topic đặt `min.insync.replicas=2`. Nếu chỉ còn dưới 2 replica in-sync, broker từ chối ghi thay vì nhận dữ liệu có thể bị mất.
- Object store chạy 1 node nên nhất quán mạnh (strong consistency), nhưng đổi lại không có tính sẵn sàng khi node đó hỏng.

**HDFS ↔ Silo (S3) (bài 3.1, 3.3).** Đề cho phép dùng object store kiểu "GG bucket" thay cho HDFS.

| HDFS | Silo trong dự án |
|---|---|
| File được chia thành block 128 MB | Object parquet. Spark đọc qua S3A, chia split theo kích thước file |
| NameNode giữ metadata | Bucket/prefix (`bronze/`, `silver/`, `gold/`) là metadata của object store |
| Mỗi block nhân bản 3 lần trên DataNode | **1 node** trên host `host` (`docs/CLUSTER_PLAN.md`). Đây là điểm lỗi đơn và nhóm chấp nhận nó |
| Write-once, append | Bronze chỉ ghi thêm (S4 `start_archive`, `src/taxi/jobs/stream.py` L443–463). Silver/gold được tính lại toàn bộ |

**Kafka (bài 5).**
- Mỗi topic có 3 partition, replication factor 3 và `min_isr` 2 (`conf/cluster.yaml`). Cụm chạy KRaft (`KAFKA_PROCESS_ROLES: broker,controller`) thay cho ZooKeeper.
- Producer bật idempotent (`enable.idempotence`) và `acks=all`, nên khi gửi lại sẽ không sinh bản ghi trùng trong một partition.
- Kafka source của Spark lưu offset trong checkpoint của query (trên Silo, `Names.checkpoint`). Nó không commit offset theo consumer group.
- Toàn đường ingestion cho kết quả **tương đương exactly-once**. Nếu một micro-batch bị chạy lại sau sự cố, checkpoint đảm bảo không mất dữ liệu. Upsert vào ES dùng `version_type: external_gte` với version là `record_version` (L298–310), nên ghi lại cùng bản ghi là idempotent.

**Spark Streaming (bài 8).**
- `trip_stream` (L280–288) đặt watermark trên event time, rồi gọi `dropDuplicatesWithinWatermark(["trip_uid", "record_version"])`. Đây là phép khử trùng có trạng thái (stateful). Bản ghi đến muộn quá watermark được đếm vào `late_dropped`, và batch sẽ xử lý chúng.
- Query chạy ở `outputMode("append")` với checkpoint trên S3 (L485–493).
- **Vì sao không dùng `window()` của Spark.** Nguồn có thể sửa hoặc huỷ chuyến (`record_version`, `record_status`). Muốn số liệu đúng thì phải *rút lại* (retract) đóng góp của bản cũ khỏi cửa sổ. Phép aggregate theo cửa sổ ở append/update mode chỉ cộng dồn và không trừ được.
- Cách làm hiện tại: `foreachBatch` upsert chuyến theo version, sau đó tìm các cửa sổ bị ảnh hưởng (`affected_windows`, L126–138). Các cửa sổ này được tính lại chính xác bằng composite aggregation trên `realtime-trips`, chỉ lấy chuyến `active` (`_composite`/`demand_docs`, L141–277). Kết quả upsert theo id `grain-zone-window_start`.

**Lambda (bài 9).**
- Batch và speed dùng chung code làm sạch: `clean_trips` (`src/taxi/cleaning.py`) được gọi trong cả `b1_silver.py` và `stream.py`.
- Hai layer bàn giao cho nhau tại `batch_cutoff`. Serving dùng alias ES có filter, và việc đổi alias là nguyên tử: một lệnh `update_aliases` (`src/taxi/orchestration/batch.py` L99–106).

**MapReduce → Spark (bài 6, 7).**
- Bài 7 so sánh: Hadoop MR lưu trên "Disk only", chỉ có Map và Reduce, chỉ chạy batch. Spark lưu "In-memory or on disk", có nhiều transformation/action, chạy được batch, iterative và streaming.
- Dự án dùng Spark (DAG in-memory) cho B1/B3. Hai job này chạy trên Spark standalone qua connection `spark_batch` (`airflow/dags/o2.py`).

**Presto/Hive/Impala → Spark SQL + ES/Kibana (bài 4.6).** Truy vấn SQL tương tác chạy trên silver/gold bằng Spark SQL (`src/taxi/jobs/query_sql.py`, V2). Truy vấn với độ trễ thấp và dashboard dùng ES/Kibana.

**Oozie → Airflow (bài 2).** Các DAG `airflow/dags/` (O2 `lambda_recompute`, `ml_retrain`…) thay cho Oozie workflow.

**ML (bài 10).**
- Spark MLlib GBT (`src/taxi/jobs/ml_train_gbt.py`) đạt WAPE 18.27%, baseline là 18.59%.
- LightGBM (`src/taxi/ml/lgbm.py`) đạt 13.96% / 14.32% / 14.49% cho h+1/h+2/h+3 trên holdout 06–08/2023 (mục 6, `docs/A2_EXPERIMENTS.md`). Vì vậy LightGBM là model phục vụ, còn MLlib GBT giữ vai trò baseline và thử nghiệm.
- Gian lận chưa dùng ML (A3 tuỳ chọn). Hiện tại S3 sàng lọc theo luật (`RULES` trong `src/taxi/jobs/s3_alerts.py`, gồm cả `fare_residual_outlier`) và hiển thị trên Kibana K7.

**Phân tích (bài 10).**
- A1/A7/A9 đọc silver (dữ liệu Spark B1 đã làm sạch) bằng `pyarrow.dataset.to_batches(filter=...)`.
- Cách đọc này đẩy filter xuống tầng partition/row group và xử lý theo từng batch, nên bộ nhớ có giới hạn. Mỗi job chỉ quét một khoảng ngày rồi gom thành bảng nhỏ, nên không cần dựng Spark job riêng.
- Bước nặng là làm sạch và join trên toàn bộ lịch sử, và bước đó vẫn chạy trên Spark.

**Hạn chế so với mô hình phân tán của môn học.**
- Cả 3 node là VM Multipass trên cùng 1 laptop. Vì vậy chịu lỗi chỉ ở mức tiến trình hoặc VM, không ở mức phần cứng.
- node1 gánh nhiều dịch vụ singleton (Kibana, Airflow, serving), và Silo là 1 node trên host.
- Stream chạy Spark `local[2]` trên node2 (`STREAM_SPARK_MASTER`) chứ không chạy trên cụm standalone.

## Phụ lục: dàn ý slide (14 slide)

1. Tiêu đề, nhóm, phân công.
2. Bài toán & người dùng: điều phối, quản lý, tài xế.
3. Dữ liệu: 689M chuyến, 2016-01 → 2026-09, chia 80/20 tại 2023-09-01.
4. 3V: 4 nguồn giả lập, trường rác, đổi schema, đồng hồ ảo 60×.
5. Kiến trúc Lambda (sơ đồ mục 3).
6. Cụm 3 máy: phân vai trò, Kafka RF 3, ES 3 node (`docs/CLUSTER_PLAN.md`).
7. EDA & làm sạch: ngưỡng vs IQR, gãy cấu trúc, PSI 80/20, DC6.
8. Batch & serving: bronze/silver/gold, `batch_cutoff`, alias hợp nhất, kiểm chứng khớp.
9. Speed & thu thập: crawler, Kafka, stream, C5 0 thiếu/0 thừa, độ trễ.
10. ML A2/A4: bảng WAPE, Top 10 điều xe, feedback loop O6.
11. Phân tích A1, A5, A7, A9: mỗi mục 1 con số chính.
12. Dashboards K0–K7 (ảnh).
13. Hiệu năng & chịu lỗi trên cụm (bảng mục 10).
14. Hạn chế, hướng phát triển, demo.
