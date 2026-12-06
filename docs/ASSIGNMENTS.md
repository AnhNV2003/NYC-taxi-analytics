# Phân công chi tiết: việc của từng người

Tài liệu này mô tả **cụ thể** việc mỗi thành viên phải làm. Định nghĩa feature, phụ thuộc và critical path
nằm ở `docs/REQUIREMENTS.md`; số liệu dữ liệu nằm ở `docs/DATA_INSIGHTS.md`.

Mỗi việc được viết thành một thẻ:

- **Làm gì**: các bước cụ thể.
- **Cần từ**: đầu vào phải có trước, và ai cung cấp.
- **Đầu ra**: file, job, index hoặc tài liệu phải có trong repo / MinIO / Elasticsearch.
- **Xong khi**: tiêu chí nghiệm thu. PR chỉ được merge khi đạt.
- **Giao cho**: ai dùng kết quả này tiếp theo.

Ký hiệu: cỡ **S** ≤ 1 ngày, **M** 2–3 ngày, **L** 4–6 ngày; **CP** = nằm trên critical path (trễ là cả nhóm
trễ). Thứ tự thẻ là thứ tự nên làm. Giai đoạn 1–3 làm trên máy cá nhân với dev stack (R2) và dữ liệu mẫu
(R5); giai đoạn 4 trên cụm nhiều máy.

Thẻ ghi **tuỳ chọn** chỉ làm sau khi phần bắt buộc đã chạy end-to-end (mức ưu tiên ở mục 4.6 của `REQUIREMENTS.md`).

## Quy tắc chung cho mọi người

- Mỗi thẻ là một (hoặc vài) branch `feat/<id>-<mô-tả>` + PR vào `main`; Conventional Commits; ít nhất một
  người khác review.
- Code Spark nằm trong `src/`, chạy được bằng `spark-submit`; notebook chỉ để trình bày.
- Mọi endpoint, đường dẫn, tham số lấy từ `.env`; không hard-code `localhost`, IP, số partition.
- Mỗi job/quy tắc có unit test; CI (`ruff` + `pytest`) phải xanh.
- Kết quả hiển thị trên Kibana thì export saved objects vào `kibana/` (theo quy ước K8).
- Mỗi người tự viết phần báo cáo (D2) cho các feature mình làm, và ghi phát hiện vào
  `docs/DATA_INSIGHTS.md` nếu có.

## Ngày 1–2: các hợp đồng phải chốt

| Người | Hợp đồng phải commit (merge vào `main` trước khi người khác code dựa trên nó) |
|---|---|
| TV1 | Schema `trips_clean` + chữ ký `read_trip_file()`, `clean_trips()` (`src/taxi/schema.py`); bản đầu `conf/cleaning_rules.yaml` (danh sách `dq_flags`, cột `is_valid_*`) |
| TV2 | Schema các batch view `gold/*`; tên index + mapping ES; quy ước `batch_cutoff` / `lambda-state` / alias; schema `ml/*` + cách chia tập |
| TV3 | Interface adapter (`adapt(envelope) -> rows | dlq`), tên topic DLQ |
| TV4 | `.env.example` (tên biến, bucket/prefix MinIO, port); envelope raw Kafka + tên topic `raw.*`; quy ước dashboard (K8) |
| TV5 | Spec + payload mẫu của G1–G4 (`docs/contracts/sources/`, `tests/fixtures/sources/`) |

---

## TV1: Dữ liệu & chất lượng

**Mục tiêu**: biến 689M dòng thô (16 phiên bản schema, nhiều lỗi) thành `silver/trips_clean` sạch, có
kiểm soát, có căn cứ EDA; là nguồn duy nhất cho mọi phân tích phía sau.

**Phối hợp chính**: TV2 (dùng silver để tính gold và bộ ML), TV3 (dùng chung rulebook trong streaming),
TV4 (Airflow chạy B1 và DC6).

### TV1-01 · R1 Canonical schema + khung làm sạch (M, CP)
- **Làm gì**:
  - Định nghĩa schema `trips_clean`: tên snake_case, kiểu cố định, gộp `airport_fee`/`Airport_fee`, cột
    `trip_uid`, `source`, `ingested_at`, `record_version`, `record_status`, `updated_at`, cột suy diễn
    (`trip_duration_min`, `pickup_date`, `pickup_hour`, `day_of_week`, `year`, `month`, `avg_speed_mph`).
  - Viết `read_trip_file(path)`: đọc **một** file parquet bất kỳ trong 16 phiên bản và ép về schema chuẩn.
  - Viết khung `clean_trips(df, rules)`: nhận rulebook, sinh `dq_flags`, `is_valid_*` (quy tắc cụ thể làm ở
    DC1–DC4). Hàm thuần trên DataFrame, chạy được với cả `read` và `readStream`.
  - Bảng mã `payment_type` 0–6, `VendorID` 1–7, `RatecodeID` 1–6/99.
- **Cần từ**: dữ liệu đã tải (`dataset/parquet/`).
- **Đầu ra**: `src/taxi/schema.py`, `src/taxi/cleaning.py`, `tests/test_schema.py`.
- **Xong khi**: unit test đọc đúng 1 file đại diện của **mỗi** phiên bản schema; chữ ký hàm đã merge ngày 1–2.
- **Giao cho**: TV2, TV3, TV5 (hợp đồng).

### TV1-02 · R5 Dữ liệu mẫu (S, CP)
- **Làm gì**: script tạo `dataset/sample/`: lịch sử 2023-06 → 2023-08, giả lập 2023-09-01 → 2023-09-07,
  và 1 file đại diện cho mỗi phiên bản schema.
- **Đầu ra**: `src/taxi/make_sample.py`, lệnh `make sample`.
- **Xong khi**: cả nhóm tạo được cùng một bộ mẫu bằng một lệnh; dung lượng đủ nhỏ để chạy trên laptop.
- **Giao cho**: cả nhóm (mọi việc giai đoạn 1–3 dùng mẫu này).

### TV1-03 · R3 Nạp 80% lịch sử vào bronze (S)
- **Làm gì**: upload 92 file 2016-01 → 2023-08 lên `bronze/historical/year=/month=/` (MinIO), giữ nguyên
  file gốc; kiểm tra số file và dung lượng.
- **Cần từ**: R2 (MinIO chạy) của TV4.
- **Đầu ra**: script upload (dùng lại `src/upload_to_minio.sh` nếu phù hợp).
- **Xong khi**: 92 file trên MinIO, checksum khớp file local.

### TV1-04 · E1 Profiling cột × tháng (S, CP)
- **Làm gì**: với mỗi cột × tháng tính kiểu, tỷ lệ null/0/âm, min, max, các percentile (p0.1 … p99.9), số
  giá trị phân biệt; tần suất các mã. Giải thích các khoảng null có lý do (phí chưa có hiệu lực).
- **Cần từ**: R1 (`read_trip_file`), R5.
- **Đầu ra**: `src/taxi/eda/profile.py` → `gold/eda/column_profile`; mục 1 của `docs/DATA_INSIGHTS.md`.
- **Xong khi**: chạy được trên toàn bộ 689M dòng; số liệu khớp EDA v1 (sai lệch phải giải thích).
- **Giao cho**: DC1–DC4 (ngưỡng), K0 (heatmap null).

### TV1-05 · E6 Chất lượng, hãng, lệch 80/20 (S, CP)
- **Làm gì**: so sánh lỗi theo hãng (Helix không có giờ trả khách, hoàn tiền hãng 2, `payment_type = 0`);
  đếm dòng trùng, cặp huỷ/hoàn tiền, timestamp ngoài tháng; tính PSI/KS giữa 80% lịch sử và 20% giả lập cho
  các biến chính.
- **Đầu ra**: `src/taxi/eda/quality.py`; danh sách vấn đề + đề xuất quy tắc (mục 6 `DATA_INSIGHTS.md`).
- **Xong khi**: mỗi vấn đề có số liệu và đề xuất xử lý; bảng PSI/KS có kết luận cho cách chia tập (DC7).
- **Giao cho**: DC1–DC4; TV2 (DC7).

### TV1-06 · DC1 Rulebook + engine (S, CP)
- **Làm gì**: định dạng `conf/cleaning_rules.yaml` (mỗi quy tắc: `id`, điều kiện, hành động
  `fix`/`flag`/`quarantine`, cột `is_valid_*` bị ảnh hưởng, dẫn chứng EDA); engine dịch YAML → biểu thức
  Spark; ghi `dq_rule_version`.
- **Đầu ra**: `conf/cleaning_rules.yaml`, `src/taxi/rules.py`, test.
- **Xong khi**: thêm một quy tắc mới chỉ cần sửa YAML; engine chạy được cả batch lẫn stream.
- **Giao cho**: TV3 (S2 dùng cùng rulebook).

### TV1-07 · DC2 Chuẩn hoá & sửa lỗi sửa được (M, CP)
- **Làm gì** (theo bảng DC2 trong REQUIREMENTS):
  - Điền 0 cho phí chưa có hiệu lực (bảng ngày hiệu lực: congestion 2019-02, airport 2021, CBD 2025-01-05);
    null + cờ `missing_fee` khi lẽ ra phải có.
  - `payment_type = 0` → `unknown_flex`, cờ `missing_meter_data`, không impute số khách.
  - `RatecodeID = 99`/null → `unknown`; VendorID 3/4/5 → `UNDOCUMENTED_<n>`.
  - Helix: thời lượng/tốc độ = null, cờ `no_dropoff_time`.
  - `tip_recorded` = (`payment_type = 1`).
  - Gắn múi giờ `America/New_York`, xử lý giờ đổi DST.
- **Đầu ra**: các quy tắc trong YAML + test dương/âm cho từng quy tắc.
- **Xong khi**: mỗi quy tắc có ít nhất 1 test dòng bị áp và 1 test dòng không bị áp.

### TV1-08 · DC3 Khử trùng & cặp huỷ (M, CP)
- **Làm gì**: gắn cờ `duplicate` cho dòng trùng chính xác (giữ 1 bản; EDA: 124,491 dòng); ghép dòng fare âm
  với dòng dương cùng chuyến → cả hai `record_status = voided` (EDA: 2.50M dòng âm khớp); dòng âm không khớp
  → `negative_amount`; với dữ liệu crawl: khử trùng theo `trip_uid`, giữ `record_version` lớn nhất.
- **Xong khi**: số dòng trùng và số cặp huỷ khớp EDA (±1%); test cho từng trường hợp.

### TV1-09 · DC4 Outlier & giá trị bất hợp lý (M, CP)
- **Làm gì**: cài các quy tắc trong bảng DC4 (quãng đường, thời lượng, tốc độ, số tiền, giá lệch mô hình,
  tổng tiền không khớp, số khách, zone 264/265, thời điểm ngoài tháng/ngoài khoảng dữ liệu → quarantine).
  Ngưỡng ban đầu từ EDA v1, chốt lại sau E2; mô hình giá kỳ vọng lấy từ E3 (TV3).
- **Cần từ**: E2 (TV1), E3 (TV3) cho ngưỡng cuối.
- **Xong khi**: tỷ lệ hợp lệ trên toàn bộ dữ liệu được báo cáo theo từng `is_valid_*`; mọi quy tắc có test.

### TV1-10 · DC5 Lưu trữ silver + quarantine (S, CP)
- **Làm gì**: ghi `silver/trips_clean/year=/month=/` (parquet ZSTD, file 128–256 MB, sắp theo
  `pickup_datetime`, dynamic partition overwrite); `silver/trips_quarantine/` kèm `reject_reason`; cột lineage
  (`source_file`, `source_row`, `trip_uid`, `dq_rule_version`, `batch_run_id`); quy ước bronze chỉ ghi thêm.
- **Xong khi**: `bronze = silver + quarantine` theo từng file; chạy lại 2 lần ra cùng kết quả.

### TV1-11 · B1 Bronze → silver (M, CP)
- **Làm gì**: job Spark (a) đọc từng file lịch sử bằng R1 → áp rulebook → ghi silver; (b) sau khi S1 (TV3) và
  S4 (TV4) xong: đọc raw crawl đã archive qua adapter S1 → R1 → rulebook → ghi silver, khử trùng theo
  `trip_uid` + `record_version`. Nhận tham số `batch_cutoff` từ Airflow (O2).
- **Cần từ**: R3, DC1–DC5; sau đó S1 (TV3), S4 (TV4), C7 (TV4).
- **Đầu ra**: `src/taxi/jobs/bronze_to_silver.py`.
- **Xong khi**: phần lịch sử chạy trên mẫu < vài phút; phần crawl khớp ground truth sau khử trùng (C5).
- **Giao cho**: TV2 (B3, B5, DC7), TV4 (task trong DAG).

### TV1-12 · DC6 Cổng kiểm tra chất lượng (M)
- **Làm gì**: task kiểm tra chạy ngay sau B1 trong DAG: đếm khớp bronze/silver/quarantine; tỷ lệ cờ theo tháng
  trong dải kỳ vọng (từ E1/E6); cột bắt buộc không null bất thường; PSI < 0.2. Mức error → dừng DAG; warn →
  ghi cảnh báo.
- **Cần từ**: O2 (TV4) để gắn vào DAG.
- **Đầu ra**: `src/taxi/jobs/dq_gates.py`, `conf/dq_expectations.yaml`, ES `dq-checks`.
- **Xong khi**: cố tình làm hỏng một file mẫu thì DAG dừng và view cũ vẫn phục vụ.

### TV1-13 · B2 Báo cáo DQ (S)
- **Làm gì**: tổng hợp kết quả DC6 + cờ theo tháng × nguồn × loại thành `gold/dq_report` / `dq_monthly`.
- **Giao cho**: K0.

### TV1-14 · E2 Đơn biến + outlier (M)
- **Làm gì**: histogram chia bin (thang log) cho quãng đường, fare, tip, tolls, total, thời lượng, tốc độ, số
  khách, các phụ phí; so sánh ngưỡng percentile / IQR / nghiệp vụ; gom các "cụm lỗi".
- **Đầu ra**: `src/taxi/eda/distributions.py` → `gold/eda/distributions`; bảng ngưỡng cuối cho DC4.
- **Giao cho**: DC4, K0.

### TV1-15 · E7 Báo cáo EDA (S)
- **Làm gì**: hoàn chỉnh `docs/DATA_INSIGHTS.md` từ E1–E6 (gom kết quả của TV2 E4, TV3 E3, TV5 E5); mỗi phát
  hiện liên kết tới quy tắc DC, feature ML hoặc biểu đồ dashboard; notebook trình bày
  `notebooks/eda/`; lệnh `make eda` chạy lại toàn bộ.
- **Xong khi**: mọi số liệu trong tài liệu tái lập được bằng `make eda`.

### TV1-16 · K0 Dashboard dữ liệu & 3V (M)
- **Làm gì**: theo quy ước K8: volume (chuyến/dung lượng theo tháng, tách 80/20), variety (timeline 16 phiên
  bản schema, tỷ trọng nguồn/định dạng), velocity (throughput so với `SIM_SPEEDUP`), heatmap null theo
  cột × tháng, cờ DQ theo thời gian, phân phối các biến.
- **Cần từ**: K8 (TV4), B4 (TV2) đẩy `gold/eda/*` lên ES.
- **Đầu ra**: saved objects trong `kibana/`, ảnh chụp cho báo cáo.

### TV1-17 · V2 Spark SQL ad-hoc (S)
- **Làm gì**: đăng ký silver/gold thành bảng Spark SQL; notebook với 10–15 truy vấn mẫu trả lời các câu hỏi
  nghiệp vụ (thành phần "query" của Lambda).

### TV1-18 · L1 Dọn code legacy (S)
- **Làm gì**: chuyển code benchmark và notebook cũ sang `legacy/` hoặc xoá; cập nhật README.

**Trên cụm (M4)**: chạy B1 trên toàn bộ 80% lịch sử, DQ gates, ghi thời gian chạy cho M6.
**Báo cáo (D2)**: chương EDA, làm sạch dữ liệu, chất lượng dữ liệu.

---

## TV2: Serving & dự báo

**Mục tiêu**: biến silver thành batch views, nối batch với speed đúng kiểu Lambda (không trùng, không hụt),
và xây chuỗi ML dự báo → khuyến nghị điều xe → feedback loop.

**Phối hợp chính**: TV1 (silver), TV3 (real-time view, cửa sổ, `processed_at`), TV4 (Airflow, K8),
TV5 (cụm zone A6 làm feature).

**Ngày 1–2**: commit schema `gold/*`, mapping ES, quy ước `batch_cutoff`/`lambda-state`/alias, schema `ml/*`.

### TV2-01 · B3 Batch views (M, CP)
- **Làm gì**: job silver → gold cho các view: `zone_hourly_demand`, `od_daily`, `daily_kpi`, `monthly_trend`,
  `zone_hour_baseline`, `dq_monthly`, `zone_net_flow`, `earnings_zone_hour`, `zone_profile_168h`. Mỗi view
  chọn đúng cột `is_valid_*` theo mục đích.
- **Cần từ**: B1 (TV1).
- **Đầu ra**: `src/taxi/jobs/silver_to_gold.py`, `gold/*`.
- **Xong khi**: tổng số chuyến của các view khớp silver (theo `is_valid_demand`); test trên mẫu.
- **Giao cho**: TV3 (baseline cho S3, A9), TV5 (A1, A6, A7), B4.

### TV2-02 · B4 Views → Elasticsearch (S, CP)
- **Làm gì**: ghi các view + `gold/eda/*` + `gold/a*_*` lên ES, index `batch-<view>`, mapping cố định.
- **Cần từ**: R2 (TV4).
- **Xong khi**: số document khớp số dòng gold; Kibana đọc được.

### TV2-03 · O3 Đổi batch view nguyên khối (S, CP)
- **Làm gì**: B4 ghi vào `batch-<view>-r<run_id>`; kiểm đếm xong mới đổi alias `batch-<view>` trong **một**
  lệnh `_aliases`; giữ 2 phiên bản để rollback.
- **Xong khi**: trong lúc recompute, dashboard không bao giờ thấy view đang ghi dở.

### TV2-04 · V1 Index + alias hợp nhất (S, CP)
- **Làm gì**: index template, mapping, alias `zone-demand` gồm `batch-zone_hourly_demand` và
  `realtime-zone-demand`; script `scripts/init_es.py` đọc replica/shard từ `.env`.
- **Giao cho**: cả nhóm (hợp đồng index).

### TV2-05 · O4 Bàn giao batch/speed tại `batch_cutoff` (M, CP)
- **Làm gì**: index `lambda-state`; alias có filter (`window_start < batch_cutoff` cho batch, `≥` cho
  real-time), cập nhật cùng `lambda-state` trong một lệnh; dọn real-time cũ bằng `delete_by_query` (giữ
  `REALTIME_RETENTION` để so sánh N4).
- **Cần từ**: S2 (TV3) có `realtime-zone-demand`; O2 (TV4) gọi task này.
- **Xong khi**: tổng chuyến qua alias theo giờ = ground truth ở cả hai phía cutoff, trước và sau recompute.

### TV2-06 · O5 Query API (M, CP)
- **Làm gì**: FastAPI `src/serving/api.py`: `GET /demand`, `/kpi`, `/forecast`, `/dispatch/top`,
  `/lambda/state`; ghép batch `< cutoff` với real-time `≥ cutoff`, trả kèm `served_from`.
- **Xong khi**: test API trả đúng khi cutoff dịch chuyển; có OpenAPI docs.
- **Giao cho**: K2 (TV3), A4.

### TV2-07 · E4 EDA thời gian (M)
- **Làm gì**: xu hướng năm/tháng, mùa vụ giờ × thứ × tháng, ngày bất thường (z-score), autocorrelation,
  baseline dự báo (WAPE lag 24h / 168h / trung bình 4 tuần), điểm gãy cấu trúc.
- **Đầu ra**: `src/taxi/eda/temporal.py` → `gold/eda/daily`, `gold/eda/seasonality`; mục 4 `DATA_INSIGHTS.md`.
- **Giao cho**: A2 (baseline), TV3 (A5), TV1 (E7).

### TV2-08 · B5 Enrichment (S)
- **Làm gì**: join zone (borough, tên), thời tiết theo giờ, ngày lễ vào silver/gold.
- **Cần từ**: X1, X2 (TV5).

### TV2-09 · DC7 Bộ dữ liệu ML (M, CP-ML)
- **Làm gì**: sinh `ml/demand_zone_hour` (lưới đầy đủ zone × giờ, lag, rolling, lịch, thời tiết, cụm zone, cờ
  giai đoạn, nhãn h+1…h+3), `ml/trip_fare`, `ml/trip_tip` (chỉ khi làm A3/A8); chia train/validation/test theo thời gian (test =
  dữ liệu crawl); `_meta.json`; **một** module sinh feature dùng chung cho train và scoring real-time.
- **Cần từ**: B1, B5, E6 (kết luận lệch 80/20), A6 (TV5, nếu có).
- **Xong khi**: test chống rò rỉ (feature tại thời điểm t chỉ dùng dữ liệu < t); `_meta.json` đầy đủ.

### TV2-10 · A2 Dự báo nhu cầu (L, CP-ML)
- **Làm gì**: GBTRegressor (Spark MLlib) dự báo h+1…h+3; tune trên validation; đánh giá trên test (crawl);
  so với baseline WAPE 19.3%; báo cáo theo cụm zone và theo giờ; lưu `models/demand/v<n>/`; ghi dự báo
  `ml-demand-forecast`.
- **Xong khi**: WAPE trên test thấp hơn baseline; có bảng sai số và feature importance.

### TV2-10b · O8 Job dự báo liên tục (M, CP-ML)
- **Làm gì**: DAG Airflow `ml_forecast` chạy mỗi giờ ảo: nạp model A2 đang dùng; dựng feature cho giờ tới bằng cùng module sinh feature của DC7 (lag lấy từ `realtime-zone-demand` sau `batch_cutoff`, từ gold trước đó); ghi dự báo h+1…h+3 cho mọi zone vào `ml-demand-forecast` kèm `model_version`; gọi A4.
- **Cần từ**: A2 (model), S2 (TV3, real-time view), O2 (TV4, khung DAG).
- **Đầu ra**: `src/taxi/jobs/forecast.py`, `airflow/dags/ml_forecast.py`.
- **Xong khi**: dự báo xuất hiện đều mỗi giờ ảo trong ≥ 3 giờ ảo liên tiếp trên dev stack; feature không dùng dữ liệu sau thời điểm dự báo.
- **Giao cho**: A4, O6, K3.

### TV2-11 · A4 Khuyến nghị điều xe (M, CP-ML)
- **Làm gì**: cung sắp có = dropoff 30 phút gần nhất (S2); cầu = dự báo do O8 sinh; chênh lệch → Top 10 zone kèm lý do;
  lưu `dispatch-recommendations`; sau 1 giờ đối chiếu thực tế → precision@10.
- **Xong khi**: Top 10 cập nhật theo giờ ảo; precision@10 được tính tự động và hiện trên K3.

### TV2-12 · O6 Feedback loop ML (M)
- **Làm gì**:
  - Mỗi giờ ảo, khi S2 đã có số chuyến thật: tính WAPE/MAE của dự báo theo zone → `ml-forecast-error`; tính precision@10 của Top 10 khuyến nghị → cập nhật `dispatch-recommendations`.
  - Sau mỗi recompute: đánh giá A2 trên batch mới nhất → `ml-eval`.
  - **Mức tối thiểu**: vượt ngưỡng → cảnh báo trên K3, retrain bằng trigger tay DAG `ml_retrain`.
  - **Mức nên có**: tự trigger `ml_retrain`; chỉ thay model nếu tốt hơn.
- **Cần từ**: O8, A4 (TV2); S2 (TV3); O2 (TV4).
- **Xong khi**: K3 hiện sai số và precision@10 theo thời gian; retrain chạy được và chỉ thay model khi tốt hơn.

### TV2-13 · K3 Dashboard điều phối & dự báo (M)
- **Làm gì**: bản đồ chênh lệch cung–cầu, bảng Top 10, dự báo vs thực tế, precision@10 theo thời gian, sai số
  mô hình.

**Trên cụm (M4)**: B3/B4 toàn bộ dữ liệu, DC7, train A2 trên đủ 80%.
**Báo cáo (D2)**: chương serving & Lambda, dự báo, điều phối và feedback loop.

---

## TV3: Speed layer & phát hiện bất thường

**Mục tiêu**: đưa dữ liệu crawl từ Kafka thành real-time view chính xác (đủ, không trùng), và xây các phân
tích về giá, gian lận, tip, thu nhập, bất thường.

**Phối hợp chính**: TV5 (fixtures các nguồn), TV4 (envelope Kafka), TV1 (rulebook), TV2 (alias, ML datasets).

**Ngày 1–2**: commit interface adapter và topic DLQ.

### TV3-01 · S1 Adapter 4 nguồn (M, CP)
- **Làm gì**: `src/taxi/adapters/<nguồn>.py` cho G1 (JSON lồng nhau, cent, v2/v3), G2 (CSV, km, ngày giờ
  `MM/DD/YYYY`), G3 (XML + JSON lines, bỏ heartbeat), G4 (bảng HTML); bỏ trường rác, quy đổi đơn vị, chuẩn
  hoá thời gian; bản ghi hỏng hoặc lệch schema → `raw.dlq` kèm lý do; map `record_version`.
- **Cần từ**: fixtures G1–G4 (TV5), envelope (TV4).
- **Xong khi**: test trên fixtures phủ **mọi loại rác/sự cố** trong bảng mục 3.2; dùng được cả trong stream và
  batch (B1).
- **Giao cho**: S2, B1 (TV1), C5.

### TV3-02 · E3 EDA hai biến + mô hình giá kỳ vọng (M)
- **Làm gì**: ma trận tương quan Pearson/Spearman; fare theo quãng đường/thời lượng tách `RatecodeID` và giai
  đoạn cước; kiểm tra tổng tiền khớp thành phần; tip theo thanh toán và loại chuyến.
- **Đầu ra**: `src/taxi/eda/bivariate.py`; hệ số mô hình giá cho DC4 và A3; mục 3 `DATA_INSIGHTS.md`.
- **Giao cho**: TV1 (DC4), A3, A8.

### TV3-03 · S2 Streaming job (L, CP)
- **Làm gì**: `readStream` `raw.*` → S1 → rulebook (DC) → khử trùng `trip_uid` có watermark → giữ phiên bản
  mới nhất → aggregate cửa sổ 5 phút (tumbling) + 1 giờ (sliding 15 phút) theo zone (pickup **và** dropoff)
  → ES `realtime-zone-demand` (upsert theo `zone + window`, có `event_time` và `processed_at`); checkpoint
  trên MinIO.
- **Cần từ**: C1 (TV4) đẩy dữ liệu vào Kafka; DC1 (TV1).
- **Xong khi**: độ trễ nguồn → ES < 30 giây ở `SIM_SPEEDUP` mặc định; restart không mất/trùng; một cửa sổ
  khớp kết quả batch trên cùng dữ liệu.

### TV3-04 · S3 Bất thường real-time (M)
- **Làm gì**: so cửa sổ hiện tại với `zone_hour_baseline` (z-score) → `realtime-alerts`; chấm điểm gian lận
  real-time bằng mô hình A3 (nếu có A3).
- **Cần từ**: B3 (TV2).

### TV3-05 · C5 Đối soát với ground truth (M)
- **Làm gì**: so dữ liệu đã crawl + chuẩn hoá với ground truth của simulator theo giờ ảo × nguồn: thiếu,
  trùng, hỏng, sai phiên bản → ES `crawler-reconciliation`.
- **Cần từ**: ground truth (TV5), S1.
- **Xong khi**: báo cáo 0 mất / 0 trùng khi crawler chạy bình thường; phát hiện đúng khi cố tình tắt crawler.

### TV3-06 · K2 Dashboard real-time (M, CP)
- **Làm gì**: bản đồ chuyến theo zone mỗi 5 phút, cung sắp có, cảnh báo S3, độ trễ pipeline; time field
  `processed_at`, tự làm mới 5–10 giây.
- **Cần từ**: K8 (TV4), O5 (TV2).

### TV3-07 · A3 Giá bất thường / gian lận (M, tuỳ chọn)
- **Làm gì**: giá kỳ vọng trên `ml/trip_fare` + phần dư; luật (tốc độ, tip > fare, tổng tiền không khớp);
  KMeans; điểm tổng hợp; đánh giá precision/recall, PR-AUC bằng nhãn gian lận simulator chèn.
- **Cần từ**: DC7 (TV2), nhãn trong ground truth (TV5).
- **Đầu ra**: `gold/a3_suspicious_trips`, ES `ml-fraud-scores`.

### TV3-08 · A5 Ngày/giờ bất thường & sự kiện (S)
- **Làm gì**: z-score theo cùng khung giờ (thành phố + zone); gắn nguyên nhân (lễ, thời tiết, chính sách);
  liệt kê ngày chưa giải thích được.
- **Đầu ra**: `gold/a5_anomalies`, ghi vào index `events` (annotation dashboard).

### TV3-09 · A8 Hành vi tip (M, tuỳ chọn)
- **Làm gì**: trên `ml/trip_tip` (chỉ chuyến thẻ): mô hình có tip / không tip và tip %; giải thích hiện tượng
  60.7% không tip ở chuyến đón ngoài Manhattan.

### TV3-10 · A9 Thu nhập tài xế (S)
- **Làm gì**: (fare + tip)/phút có khách theo zone × giờ × loại ngày từ `earnings_zone_hour`, khoảng tin cậy
  bootstrap; ghi rõ giới hạn (chưa tính thời gian chờ).

### TV3-11 · K6 Dashboard tài xế & tip (S) · TV3-12 · K7 Dashboard gian lận & bất thường (S)
- **K6**: $/phút theo zone × giờ, sân bay vs nội thành, tốc độ theo giờ, tip % và tỷ lệ không tip (nếu có A8).
- **K7**: danh sách chuyến nghi vấn + điểm, phân bố theo hãng/zone/thời gian (nếu có A3), lịch ngày bất thường, cảnh báo
  real-time.

### TV3-13 · O7 Test end-to-end Lambda (M)
- **Làm gì**: `make test-lambda`: chạy simulator + crawler + S2 trong N giờ ảo, gọi recompute, kiểm tra
  (a) tổng qua alias/API khớp ground truth quanh cutoff, (b) bản sửa muộn được batch sửa đúng, (c) real-time
  cũ đã dọn, (d) recompute lỗi không làm hỏng view đang phục vụ.
- **Cần từ**: O4 (TV2), C7 (TV4).

**Trên cụm (M5, M6)**: S2/S3 trên Spark cluster, đo độ trễ, chạy lại O7.
**Báo cáo (D2)**: chương speed layer, đối soát, phát hiện bất thường/gian lận, tip và thu nhập; dẫn demo.

---

## TV4: Hạ tầng, crawler & Airflow

**Mục tiêu**: mọi người có môi trường chạy được từ ngày 1; dữ liệu giả lập được crawl liên tục, đủ và đúng
vào Kafka; pipeline được điều phối bằng Airflow; cuối kỳ dẫn dắt dựng cụm nhiều máy.

**Phối hợp chính**: TV5 (spec nguồn), TV3 (envelope → adapter), TV1/TV2 (job chạy trong DAG), cả nhóm (K8).

**Ngày 1–2**: commit `.env.example`, envelope Kafka + tên topic, quy ước dashboard (K8).

### TV4-01 · R2 Dev stack (M, CP)
- **Làm gì**: `docker/compose.dev.yaml`: MinIO, Kafka (KRaft, 1 broker), Elasticsearch (single-node, heap
  1 GB), Kibana, Airflow + PostgreSQL (profile `orchestration`); script khởi tạo bucket, topic, index
  template (đọc partition/replica từ `.env`).
- **Xong khi**: trên máy ~16 GB RAM một lệnh `up` lên đủ dịch vụ; một Spark job `local[*]` đọc/ghi MinIO;
  hướng dẫn trong `docs/README.md`.
- **Giao cho**: cả nhóm.

### TV4-02 · R4 CI (S)
- **Làm gì**: GitHub Actions chạy `ruff` + `pytest` (+ test import DAG); đặt làm required check của `main`.

### TV4-03 · C0 Khung crawler (M, CP)
- **Làm gì**: thư viện chung `src/crawlers/common/`: envelope `{source, crawler_id, crawled_at, request,
  content_type, payload}`; checkpoint bền (MinIO hoặc topic compacted); retry/backoff, tôn trọng
  `Retry-After`; rate limit; producer Kafka idempotent; metrics → ES `crawler-metrics`; endpoint `/health`;
  API key từ `.env`, không ghi vào log.
- **Xong khi**: tắt/bật crawler giữa chừng không mất dữ liệu (C5 kiểm).

### TV4-04 · C1 Crawler REST cho G1 (M, CP)
- **Làm gì**: poll + phân trang cursor; xử lý 429/5xx/timeout; nhận diện API v2 → v3; lưu cursor.
- **Cần từ**: spec + fixtures G1 (TV5); G1 chạy được để test tích hợp.
- **Xong khi**: chạy liên tục ≥ 1 giờ thật với tỷ lệ lỗi mặc định của simulator mà C5 báo đủ dữ liệu.
- **Giao cho**: TV3 (S2 có dữ liệu thật).

### TV4-05 · C2 Crawler file cho G2 (S)
- **Làm gì**: theo dõi listing, tải file mới, bỏ qua `.tmp`, nhận diện file nộp lại (cùng tên, khác
  checksum).

### TV4-06 · S4 Archive raw vào bronze (S)
- **Làm gì**: job đọc `raw.*` từ Kafka ghi nguyên bản vào `bronze/crawl/<source>/ingest_date=/`.
- **Giao cho**: TV1 (B1 phần crawl).

### TV4-07 · O2 Airflow DAGs (M, CP)
- **Làm gì**: DAG `lambda_recompute` (`compute_cutoff` → B1 → DC6 → B3 → O3 → O4 → đánh giá O6), lịch tính
  từ `SIM_SPEEDUP`, `max_active_runs=1`; DAG `ml_retrain`; DAG `maintenance`; `SparkSubmitOperator` với
  connection từ `.env`; ghi `batch-runs` vào ES; `make recompute`.
- **Cần từ**: các job của TV1/TV2 (có thể dùng job giả lúc đầu).
- **Xong khi**: DAG chạy ≥ 3 chu kỳ liên tiếp trên mẫu; một task lỗi thì view cũ vẫn phục vụ.

### TV4-08 · K8 Nền tảng dashboard (S, cần trước K2)
- **Làm gì**: thư mục `kibana/` + `scripts/kibana_sync.py` (import/export saved objects); data view; quy ước
  time field (`processed_at` cho real-time); index `events` (annotation); index `trips-sample`; bộ lọc
  chung; bảng màu cố định theo hãng/nguồn; script chụp ảnh dashboard.
- **Xong khi**: dựng lại toàn bộ dashboard trên máy mới bằng một lệnh.
- **Giao cho**: cả nhóm.

### TV4-09 · C3 Crawler push cho G3 (S)
- **Làm gì**: giữ kết nối SSE dài; reconnect với `Last-Event-ID`; lọc heartbeat và event không phải chuyến.

### TV4-10 · C6 Backfill / catch-up (M)
- **Làm gì**: metric `crawl_lag`; phát hiện khoảng trống khi khởi động hoặc khi C5 báo thiếu; luồng catch-up
  song song (G1 theo khoảng `from/to`, G2 duyệt lại listing, G3 `Last-Event-ID` cũ); ưu tiên khoảng sắp hết
  hạn lưu; quá hạn → ghi `crawler-gaps`.
- **Xong khi**: tắt crawler 24 giờ ảo rồi bật lại → C5 báo 0 mất; tắt quá hạn lưu → khoảng mất báo đúng.

### TV4-11 · C7 Thu thập bản sửa/huỷ (M)
- **Làm gì**: C1 poll `?updated_since=`; C2 xử lý file nộp lại chỉ gửi dòng đổi; envelope mang
  `record_version`.
- **Giao cho**: TV3 (S1/S2), TV1 (B1 upsert).

### TV4-12 · K4 Dashboard crawler (S) · TV4-13 · K5 Dashboard Lambda & pipeline (S)
- **K4**: throughput từng nguồn, lỗi 429/5xx, DLQ, `crawl_lag`, catch-up, khoảng mất, bản sửa/huỷ, kết quả C5.
- **K5**: các lần chạy Airflow, mốc `batch_cutoff`, phần phục vụ từ batch / real-time, so sánh batch vs
  stream, kết quả DQ gate.

### TV4-14 · M1 Kiểm kê máy + mạng (S) · TV4-15 · M2 Compose cho từng vai trò (M) · TV4-16 · M9 Deploy + healthcheck (M)
- **M1**: danh sách máy (CPU/RAM/đĩa), IP Tailscale, phân vai trò, mở port, đồng bộ giờ.
- **M2**: `docker/compose.cluster.<vai-trò>.yaml` + `.env` cho Kafka 3 broker, ES cluster, MinIO distributed,
  Spark master/worker, Airflow, simulator, crawlers.
- **M9**: `scripts/deploy.sh <vai-trò>`; `scripts/healthcheck.py` kiểm Kafka ISR, ES `green`, MinIO đủ node,
  Spark workers, Airflow, đồng hồ simulator, crawler `/health`, `lambda-state`.

### TV4-17 · D1 Script end-to-end (S)
- **Làm gì**: `Makefile`: `make up`, `make sample`, `make sim`, `make crawl`, `make batch`, `make stream`,
  `make eda`, `make recompute`, `make test-lambda`; chạy được cả dev lẫn cluster.

**Trên cụm**: **dẫn dắt M3–M7**: dựng cụm bằng M9, phân công cả nhóm chạy M4/M5, tuning và đo đạc (M6),
kịch bản chịu lỗi (M7).
**Báo cáo (D2)**: chương hạ tầng, thu thập dữ liệu (crawler), điều phối Airflow, số liệu hiệu năng.

---

## TV5: Simulator & phân tích thị trường

**Mục tiêu**: dựng "thế giới bên ngoài": 4 nguồn dữ liệu sống, dựng từ 20% dữ liệu thật, có rác và sự cố
giống thực tế, có ground truth để kiểm chứng; sau đó làm phân tích thị trường và chính sách.

**Phối hợp chính**: TV4 (crawler đọc nguồn), TV3 (adapter parse payload, C5 dùng ground truth), TV2 (dùng
cụm zone A6).

**Ngày 1–2**: commit spec + payload mẫu G1–G4. Đây là việc **chặn nhiều người nhất** trong tuần đầu.

### TV5-01 · Spec + payload mẫu G1–G4 (S, CP)
- **Làm gì**: mỗi nguồn một file `docs/contracts/sources/<nguồn>.md` (endpoint, xác thực, phân trang, schema,
  đơn vị, danh sách rác/sự cố, đổi version) + payload mẫu thật trong `tests/fixtures/sources/<nguồn>/` phủ
  **mọi** loại rác/sự cố.
- **Xong khi**: TV3 viết adapter và TV4 viết crawler chỉ dựa trên spec + fixtures, không cần hỏi lại.
- **Giao cho**: TV3, TV4.

### TV5-02 · X1 Thời tiết + ngày lễ (S) · TV5-03 · X2 Zone GeoJSON (S)
- **X1**: thời tiết theo giờ NYC 2016 → nay (nhiệt độ, mưa, tuyết, gió), lịch ngày lễ US → `bronze/external/`.
- **X2**: shapefile taxi zone → GeoJSON + tâm zone + bảng zone lookup (borough, service zone) cho Kibana.
- **Giao cho**: TV2 (B5), cả nhóm (bản đồ).

### TV5-04 · G0 Lõi simulator (M, CP)
- **Làm gì**:
  - `trip_uid` ổn định = hash(file tháng, vị trí dòng).
  - `available_at` = dropoff + độ trễ theo nguồn + jitter (~2% trễ nhiều giờ).
  - Đồng hồ ảo (`SIM_START`, `SIM_SPEEDUP`, `SIM_END`, `GET /clock`, bắt đầu được ở mọi mốc).
  - Materialize 37 file → kho riêng cho từng nguồn, sắp theo `available_at`, partition theo giờ ảo.
  - Thư viện chèn rác/sự cố theo `simulator.yaml` (seed cố định).
  - Luồng sửa/huỷ (`version`, `updated_at`), giới hạn thời gian lưu, chuyến gian lận có nhãn (chỉ khi làm A3).
  - Ground truth manifest theo giờ ảo × nguồn (số chuyến, `trip_uid` bị làm hỏng/nhân bản, phiên bản cuối,
    nhãn gian lận).
- **Cần từ**: R1 (interface), R5.
- **Xong khi**: build lại 2 lần ra kết quả giống hệt; tổng chuyến các nguồn = 136,557,010.
- **Giao cho**: G1–G4; TV3 (C5, A3).

### TV5-05 · G1 Curb REST API (M, CP)
- **Làm gì**: FastAPI, API key, phân trang cursor, JSON lồng nhau, tiền theo cent, ISO-8601 có offset, 429 +
  `Retry-After`, 5xx ngẫu nhiên, lên v3 từ 2025-01-05, `updated_since`, truy vấn theo khoảng thời gian, hạn
  lưu 72 giờ ảo.
- **Xong khi**: chạy liên tục ≥ 1 giờ thật; dữ liệu công bố khớp ground truth.
- **Giao cho**: TV4 (C1) ngay khi có bản chạy được.

### TV5-06 · G2 CMT file drop (M) · TV5-07 · G3 Myle/Helix push (M)
- **G2**: CSV.gz mỗi 15 phút ảo, header riêng, km, ngày giờ `MM/DD/YYYY hh:mm AM`, file `.tmp` đang ghi, file
  nộp lại (bản sửa), xoá file cũ hơn 7 ngày ảo.
- **G3**: SSE, Myle gửi XML, Helix gửi JSON lines, heartbeat và event không liên quan, `Last-Event-ID` replay
  được 1 giờ ảo.

### TV5-08 · G4 TLC portal HTML (M) · TV5-09 · C4 Scraper HTML (M)
- **G4**: trang HTML nhiều trang: tổng hợp zone × giờ + bảng "chuyến gần đây", quảng cáo, script, giá trị có
  định dạng hiển thị (`$1,234.50`, `1.2k`), đổi layout ở một mốc thời gian.
- **C4**: scraper phân trang, parse bảng, chịu được đổi layout (selector dự phòng), ghi envelope lên Kafka
  qua khung C0 (TV4).

### TV5-10 · E5 EDA không gian (M)
- **Làm gì**: độ tập trung (Lorenz, Gini), top zone/OD, ma trận OD, dòng xe ròng theo giờ, hồi phục sau COVID
  theo zone, xu hướng ngoại ô 2025, sân bay.
- **Đầu ra**: `src/taxi/eda/spatial.py` → `gold/eda/zone_*`; mục 5 `DATA_INSIGHTS.md`.

### TV5-11 · A6 Phân cụm zone (S, tuỳ chọn)
- **Làm gì**: KMeans trên `zone_profile_168h`, chọn k bằng silhouette, đặt tên cụm → `gold/a6_zone_clusters`.
- **Giao cho**: TV2 (feature cho A2 nếu có), bộ lọc dashboard.

### TV5-12 · A1 Thống kê & xu hướng (M)
- **Làm gì**: KPI theo tháng/năm, phân rã xu hướng/mùa vụ, điểm gãy, độ tập trung, tỷ trọng Manhattan / sân
  bay / ngoại ô, thị phần hãng → `gold/a1_*`, ES `analytics-trend`.

### TV5-13 · A7 Tác động chính sách (M)
- **Làm gì**: difference-in-differences cho phí CBD 2025 (19 zone CBD vs ngoài CBD) và phụ phí 2019 (nội
  Manhattan vs còn lại); kiểm tra xu hướng song song; chỉ số: số chuyến, tốc độ, giá → `gold/a7_policy_did`.

### TV5-14 · K1 Dashboard thị trường & chính sách (M)
- **Làm gì**: chuyến/doanh thu theo tháng có annotation, giá trung bình, heatmap giờ × thứ, mùa vụ, thị phần
  hãng, bản đồ zone, đường cong tập trung, kết quả A7.

**Trên cụm (M5)**: simulator chạy đủ 20% trên một máy riêng (đóng vai "bên ngoài").
**Báo cáo (D2)**: chương nguồn dữ liệu & 3V (simulator, rác, sự cố), phân tích thị trường và chính sách.

---

## Lịch theo giai đoạn (tóm tắt)

| Giai đoạn | TV1 | TV2 | TV3 | TV4 | TV5 |
|---|---|---|---|---|---|
| 1. Nền tảng | R1, R5, R3, E1, E6, DC1–DC4 | Hợp đồng gold/ES/ML; E4 trên mẫu | Interface adapter, DLQ; E3 trên mẫu | R2, R4, quy ước K8 | Spec + fixtures G1–G4, X1, X2 |
| 2. Nguồn + batch | DC5, B1 (lịch sử), DC6, B2, E2 | B3, B4, O3, B5 | S1, E3 | C0, C1, C2, S4, O2 | G0, G1, G2, G3, E5 |
| 3. Speed, ML, dashboard | B1 ghép crawl, E7, K0, V2 | V1, O4, O5, E4, DC7, A2, O8, A4, O6, K3 | S2, S3, C5, K2, A5, A9, K6, K7, O7; tuỳ chọn A3, A8 | K8, C3, C6, C7, K4, K5, M1, M2, M9, D1 | G4, C4, A1, A7, K1; tuỳ chọn A6 |
| 4. Nhiều máy | M4 (B1 + DQ) | M4 (gold, DC7, A2) | M5, chạy lại O7 | M3, M6, M7 (dẫn dắt) | M5 (simulator) |
| 5. Bàn giao | Báo cáo EDA, làm sạch; L1 | Báo cáo serving, ML | Báo cáo stream, bất thường; demo | Báo cáo hạ tầng, hiệu năng | Báo cáo nguồn & 3V, thị trường |

## Các điểm bàn giao quan trọng (ai chờ ai)

| Khi xong | Người làm | Mở khoá cho |
|---|---|---|
| R1 (chữ ký hàm) | TV1 | TV2, TV3, TV5 bắt đầu code |
| R2 (dev stack) | TV4 | Cả nhóm chạy MinIO/Kafka/ES/Airflow |
| Spec + fixtures G1–G4 | TV5 | TV3 (S1), TV4 (C1–C3), TV5 (C4) |
| R5 (mẫu) | TV1 | Cả nhóm làm EDA/job trên mẫu; TV5 (G0) |
| DC1 (rulebook) | TV1 | TV3 (S2 dùng cùng quy tắc) |
| G1 chạy được | TV5 | TV4 (C1 test tích hợp) |
| C1 đẩy dữ liệu vào Kafka | TV4 | TV3 (S2 chạy thật) |
| B1 (silver lịch sử) | TV1 | TV2 (B3, B5, DC7) |
| B3 (gold) | TV2 | TV3 (S3, A9), TV5 (A1, A6, A7) |
| A6 (cụm zone, nếu có) | TV5 | TV2 (feature A2) |
| DC7 (ML datasets) | TV2 | TV2 (A2); TV3 (A3, A8 nếu làm) |
| S2 (real-time view) | TV3 | TV2 (O4, O8, A4) |
| O8 (dự báo mỗi giờ ảo) | TV2 | TV2 (A4, O6), K3 |
| O2 (DAG) | TV4 | TV1 (DC6), TV2 (O4, O6) gắn task vào pipeline |
| K8 (nền tảng dashboard) | TV4 | Mọi dashboard K0–K7 |
| Feature freeze | Cả nhóm | M3: dựng cụm |
