# Hướng dẫn môi trường

Tài liệu chính của project:

- [`REQUIREMENTS.md`](REQUIREMENTS.md): requirements, phạm vi, danh sách feature, critical path.
- [`ASSIGNMENTS.md`](ASSIGNMENTS.md): việc cụ thể của từng thành viên.
- [`DATA_INSIGHTS.md`](DATA_INSIGHTS.md): kết quả khám phá dữ liệu (EDA v1).

## 1. Cài đặt

```bash
python3 -m venv venv
venv/bin/pip install -r requirements-dev.txt
cp .env.example .env    # đặt mật khẩu Silo và KIBANA_ENCRYPTION_KEY (≥ 32 ký tự)
```

Yêu cầu: Docker (có Compose v2), Java 17+ (cho Spark), máy khoảng 16 GB RAM trở lên. Elasticsearch cần
`vm.max_map_count` ≥ 1048576 (`sudo sysctl -w vm.max_map_count=1048576`).

## 2. Dev stack (1 máy)

Các service nằm trong `docker/compose.dev.yaml`; phiên bản xem mục 3.0 của `REQUIREMENTS.md`.

| Lệnh | Việc |
|---|---|
| `make up` | Bật Silo, Kafka, Elasticsearch, Kibana; tạo bucket và các topic `raw.*` |
| `make up-all` | Như trên + Airflow (build image lần đầu) |
| `make smoke` | Kiểm tra Spark ghi/đọc Silo và Kafka; ES, Kibana phản hồi |
| `make ps` / `make logs S=kafka` | Trạng thái / log |
| `make down` | Tắt tất cả, giữ dữ liệu trong volume |

Địa chỉ trên máy chạy stack (mặc định chỉ bind `127.0.0.1`):

| Service | Địa chỉ |
|---|---|
| Silo S3 API / console | http://localhost:9000 · http://localhost:9001 (đăng nhập bằng `MINIO_ROOT_*`) |
| Kafka (client trên host) | `localhost:9092` |
| Elasticsearch | http://localhost:9200 |
| Kibana | http://localhost:5601 |
| Airflow | http://localhost:8080 (dev: không cần đăng nhập) |

Spark không chạy container: job chạy `local[*]` trong venv, hoặc trong container Airflow khi chạy qua
DAG. Xem UI từ máy khác thì dùng SSH tunnel, ví dụ `ssh -L 5601:localhost:5601 <máy-chạy-stack>`.

## 3. Dữ liệu

```bash
PYTHONPATH=src venv/bin/python src/download_reference_data.py   # bảng zone lookup
PYTHONPATH=src venv/bin/python src/install_dataset.py           # yellow taxi 2016-01 → mới nhất
```

`install_dataset.py` tải vào `dataset/parquet/YYYY/MM/` (khoảng 9.6 GB):

- Giới hạn khoảng thời gian: `--start 2020-01 --end 2024-12`.
- Chạy lại an toàn: file đã tải xong được bỏ qua; file tải dở (`.part`) không bao giờ bị coi là hoàn
  tất. Script trả exit code 1 nếu còn file lỗi, chạy lại để tải tiếp.
- Mạng nội bộ có proxy chặn CDN của TLC (`d37ci6vzurychx.cloudfront.net`) sẽ trả 403.

Nạp phần lịch sử (trước `SIM_START`, mặc định 2016-01 → 2023-08, 92 file) vào Silo
`bronze/historical/year=/month=/`:

```bash
make bronze              # chạy lại an toàn: file đã có thì bỏ qua, bronze không bao giờ bị ghi đè
```

Dữ liệu mẫu cho máy yếu (R5), khoảng 160 MB: `make sample` tạo `dataset/sample/` gồm
`parquet/` (lịch sử 2023-06 → 2023-08 và tuần giả lập 2023-09-01 → 2023-09-07, cùng layout với
`dataset/parquet/`), `schema/` (mỗi phiên bản schema TLC một file 20.000 dòng, hiện có 9 phiên bản)
và `manifest.json`. Dùng mẫu thay dữ liệu đầy đủ bằng cách đặt biến môi trường:

```bash
make sample
export DATASET_DIR=dataset/sample/parquet HISTORICAL_START=2023-06-01
make bronze sim-build    # sim-build từ mẫu cho đúng kho giả lập của tuần dev
```

Phần giả lập (`SIM_START` → `SIM_END`) **không** nạp vào bronze; simulator đọc trực tiếp từ
`dataset/parquet/`. `.env.example` mặc định giả lập 1 tuần (`SIM_END=2023-09-08`); đặt
`SIM_END=2026-10-01` để chạy đủ 20%.

## 4. Nguồn giả lập và crawler

```bash
make sim-build   # G0: materialize SIM_START → SIM_END vào dataset/sim_store (1 tuần dev: vài giây)
make sim         # G1-G4 ở http://localhost:8000 (đồng hồ ảo: GET /clock)
make crawl       # C1-C4: kéo liên tục từ simulator, ghi envelope vào Kafka raw.*
```

- Contract từng nguồn: [`contracts/sources.md`](contracts/sources.md).
- Đồng hồ ảo lưu ở `dataset/sim_store/clock.json`: restart simulator thì chạy tiếp. Muốn chạy lại
  từ đầu thì xoá file này; muốn bắt đầu ở mốc khác thì đặt `SIM_CLOCK_START=2023-09-03T00:00:00`.
- Checkpoint crawler nằm ở `s3a://taxi-data/state/crawler/`. Metrics ghi vào ES `crawler-metrics`,
  khoảng dữ liệu mất (quá hạn lưu) ghi vào `crawler-gaps`.
- Chạy đủ 20% (`SIM_END=2026-10-01`): build khoảng 15 phút, ~7 GB; tổng 136,557,010 chuyến.

## 5. Speed layer

```bash
make stream   # S2: Kafka raw.* -> adapter S1 -> làm sạch -> ES; S4: raw -> bronze/crawl
```

- Hai query S2: `s2_speed` (chuyến) và `s2_side` (bản ghi lỗi, portal); S4 `s4_archive`.
- **Watermark** (`--watermark`, mặc định 24 giờ ảo = chu kỳ batch recompute): event time =
  `pickup_datetime` kẹp bởi `updated_at` (chuyến không thể xảy ra sau lúc nguồn ghi nhận; dữ liệu
  giả lập có pickup rác ở tương lai, tới 2026 trong file 2024-06, không kẹp thì watermark nhảy vọt và
  bỏ hết dữ liệu sau đó). Spark khử trùng `(trip_uid, record_version)` trong watermark
  (`dropDuplicatesWithinWatermark`) và bỏ chuyến có event time cũ hơn watermark của micro-batch
  trước: bản sửa/chuyến đến quá muộn do batch (B1) xử lý. Số bị bỏ, watermark, số key trong state:
  `stream-metrics` (`late_dropped`, `watermark`,
  `dedupe_state_rows`).
- `realtime-trips`: mỗi chuyến một document (id = `trip_uid`, external version = `record_version`),
  nên bản lặp bị bỏ, bản sửa/huỷ thay bản cũ.
- `realtime-zone-demand` (upsert theo id; query S2 ở append mode, id `grain-zone-window_start`): `grain` = `5m` (tumbling),
  `1h` (tumbling, khớp `batch-zone_hourly_demand`) và `1h_slide15m` (1 giờ trượt 15 phút). Mỗi
  micro-batch tính lại chính xác các cửa sổ bị ảnh hưởng từ `realtime-trips` (ô 5 phút cộng dồn), nên
  bản sửa và bản huỷ trong watermark làm giảm/đổi số đúng (aggregate stateful của Spark chỉ cộng thêm,
  không rút lại được). Document có `event_time` (sự kiện mới nhất trong cửa sổ) và `processed_at`.
  Truy vấn phải lọc `grain` (API, Kibana, ML đã lọc `1h`/`5m`).
- Bản ghi lỗi: Kafka `raw.dlq` + ES `dlq-records`; độ trễ mỗi batch: ES `stream-metrics`.
- Checkpoint: `s3a://taxi-data/checkpoints/s2_speed_wm`, `s2_side`, `s4_archive` (query có state
  nên không dùng lại checkpoint cũ `s2_speed`; lần đầu đọc lại Kafka từ đầu, upsert idempotent).
- Chạy bản thử không đụng hệ thống: `--prefix t- --no-archive` (topic `t-raw.*`, index `t-*`,
  checkpoint `t-*`).
- Đo 2026-12-15: phát lại 2,833 envelope thật từ `bronze/crawl` (365,430 chuyến, 10 ngày ảo, nén
  40 lần, có đợt catch-up sau khi crawler dừng) vào bản thử, so với `realtime-zone-demand` đang chạy:
  watermark 24 giờ: thiếu 104 chuyến (0.03%), 2,265 bản ghi bị bỏ vì muộn (chủ yếu bản sửa/huỷ),
  1h_slide15m ở phút :00 khớp 1h 25,266/25,266, state tối đa 232,796 key, batch TB 8.2 s (tối đa
  20.8 s); watermark 6 giờ: thiếu 906 chuyến, bỏ 6,509 bản ghi. Phần bị bỏ do B1 xử lý lại.
### Đối soát crawl (C5)

```bash
make reconcile                 # đọc bronze/crawl (chưa có thì đọc thẳng Kafka), so với ground truth
make reconcile FROM=kafka UNTIL=2023-09-02T00:00
```

- So theo giờ ảo công bố (`first_available_at`) x nguồn: `expected`, `crawled`, `missing`, `extra`
  (uid lạ), `duplicates`, `wrong_final_version`, `corrupt_in_dlq`; portal so từng (giờ, zone) với
  đáp án (`missing`, `mismatch`).
- Chỉ tính bản ghi công bố trước `until - 15 phút ảo` (`--lag-minutes`); `--since` để bỏ phần trước
  khi crawler chạy. Kết quả in ra màn hình và ghi ES `crawler-reconcile` (id `giờ-nguồn`, chạy lại
  thì ghi đè). Exit code 1 nếu còn bản ghi mất trong giờ đã trọn cửa sổ (`--no-fail` để bỏ qua).

## 6. Dữ liệu ngoài (X1, X2)

```bash
make external
```

- X1 `taxi.jobs.x1_external`: thời tiết theo giờ NYC 2016-01-01 → 2026-09-30 từ Open-Meteo archive
  (tải từng năm, cache `dataset/reference/weather/`), lưu theo **giờ New York** (`time`) kèm
  `time_utc` → `s3a://taxi-data/reference/weather_hourly/`. Ngày lễ liên bang Mỹ tính trong code, có
  cả ngày nghỉ bù (`is_observed`) → `reference/holidays/`.
- X2 `taxi.jobs.x2_zones`: shapefile taxi zone của TLC → `dataset/reference/taxi_zones.geojson`
  (EPSG:4326) và `taxi_zone_centroids.csv` (LocationID, borough, zone, lat, lon), chép lên
  `reference/`, và index ES `zones` (`location` kiểu `geo_point`) cho bản đồ Kibana. Đổi toạ độ
  State Plane (EPSG:2263) bằng công thức Lambert Conformal Conic trong code, không cần pyproj.
  Zone 264/265 (Unknown) không có hình.

## 7. Batch layer (B1, B3, B4)

Chạy lần lượt, mỗi bước một lệnh (`RUN_ID=...` để đặt `run_id`, mặc định tự sinh theo giờ UTC):

```bash
make silver START=2023-06 END=2023-08   # B1: bronze -> silver (bỏ START/END = toàn bộ lịch sử)
make gold                               # B3: silver -> gold/<view>/ (CUTOFF mặc định SIM_START)
make publish                            # B4: gold -> Elasticsearch, đổi alias batch-<view>
```

- **B1** (`taxi.jobs.b1_silver`): mỗi file bronze thành đúng một partition
  `silver/trips_clean/year=/month=` (tháng của file, không phải tháng pickup) và
  `silver/trips_quarantine/year=/month=`; parquet ZSTD, sắp theo `pickup_datetime`, ghi đè partition
  (dynamic overwrite). Mỗi tháng kiểm `bronze = silver + quarantine` (lệch thì dừng) và ghi
  `silver/_manifest/<YYYY-MM>.json`. Chạy lại sẽ bỏ qua tháng đã khớp cùng rule version; `FORCE=1` để
  tính lại. Phần crawl: `write_crawl(spark, crawl_df, run_id, cutoff)` nhận DataFrame BASE_SCHEMA từ
  adapter S1, giữ `record_version` mới nhất mỗi `trip_uid`, partition theo tháng pickup (≥ SIM_START).
- **B3** (`taxi.jobs.b3_gold`): chỉ dùng pickup < `CUTOFF`. View: `zone_hourly_demand`, `od_daily`,
  `daily_kpi`, `monthly_trend`, `dq_monthly`, và các view hồ sơ tính trên lưới zone × giờ đầy đủ của 8
  tuần trước cutoff (`--weeks`): `zone_hour_baseline`, `zone_profile_168h`, `zone_net_flow`,
  `earnings_zone_hour`. Ghi kèm `gold/_manifest.json` (`run_id`, `batch_cutoff`, số dòng).
- **B5** (`taxi.jobs.b5_enrich`, gọi trong B3): làm giàu từ `reference/` (X1, X2) và zone lookup.
  `zone_hourly_demand` thêm `service_zone`, `zone_lat`/`zone_lon` (tâm zone X2), thời tiết giờ đó
  (`temperature_2m`, `precipitation`, `rain`, `snowfall`, `wind_speed_10m`, `weather_code`, khớp theo
  giờ đồng hồ New York) và `holiday`/`is_holiday` (kể cả ngày nghỉ bù); `daily_kpi` thêm
  `temperature_mean`, `precipitation_sum`, `snowfall_sum`, `wind_speed_max`, `holiday`, `is_holiday`.
  Cột cũ giữ nguyên tên và thứ tự, số dòng không đổi. Feature ML (DC7/A2/O8) vẫn đọc cùng các bảng
  `reference/` qua `taxi.ml.data.reference` để train và chấm điểm real-time dùng chung một code.
- **B4** (`taxi.jobs.b4_publish`): ghi vào index mới `batch-<view>-r<run_id>`, kiểm số document = số
  dòng gold rồi mới đổi alias `batch-<view>` trong một lệnh `_aliases`; giữ 2 phiên bản, xoá bản cũ
  hơn; ghi `batch-runs`. View lớn (`zone_hourly_demand`, `od_daily`) mặc định chỉ đẩy 12 tháng trước
  cutoff (`SINCE=all` để đẩy hết, hoặc `SINCE=YYYY-MM-DD`).

Quy ước document ES (speed layer dùng giống hệt): `zone_id`, `borough`, `zone_name`, `window_start` /
`window_end` ISO-8601 kèm offset New York, `grain` (`1h`/`1d`), `layer`, `run_id`, `batch_cutoff`, chỉ
số `pickups`, `dropoffs`, `revenue`, `avg_fare`, `avg_distance`, `avg_duration_min`.

### Cổng chất lượng DC6 và báo cáo DQ (B2)

Task `dc6_dq_gates` của DAG `lambda_recompute` chạy sau B1
(`python -m taxi.jobs.dc6_gates --run-id <id>`; `--profile-only` chỉ cập nhật profile). Mỗi tháng x
nguồn của silver được profile một lần: số dòng, tỉ lệ từng cờ, tỉ lệ null cột bắt buộc, histogram
`trip_distance`, `fare_amount`, `trip_duration_min`. Profile cache ở `silver/_dq/`; tháng lịch sử
chỉ tính lại khi manifest B1 đổi. Ngưỡng nằm trong `conf/dq_gates.yaml`, lấy từ profile 92 tháng
lịch sử: warn khoảng 2x, error khoảng 5x mức cao nhất đã quan sát. PSI so với gộp 3 tháng trước cùng
nguồn (warn 0.1, error 0.25). Kết quả ghi vào `gold/dq_report` và ES `dq-checks` (một doc
`kind=summary` + mỗi vi phạm một doc). Có lỗi mức error thì DAG dừng trước B3, view cũ vẫn phục vụ.

Lần chạy đầu bắt được lỗi rulebook: 84-93% chuyến quý 1/2021 bị gắn `missing_fee` vì TLC chỉ ghi
`airport_fee` từ 2021-03-29. Rule 1.1.0 dời ngày hiệu lực. Sau khi B1 tính lại 92 tháng: 2,107
kiểm tra, 0 error, 1 warn (PSI `trip_duration_min` 2020-04 = 0.176, COVID).

## 8. Kiểm tra code

```bash
make lint   # ruff check + ruff format --check (PEP 8, dòng ≤ 100 ký tự)
make test   # pytest
```

## Điều phối và demo trên một máy

Từ checkout mới (đã có `venv` và `.env`, mục 1), `make demo` chạy lần lượt (xem `make -n demo`):

```bash
make up-all                                   # Silo, Kafka, ES, Kibana, Airflow + bucket, topic
venv/bin/python src/download_reference_data.py
venv/bin/python src/install_dataset.py        # bỏ qua file đã tải
make external                                 # X1 thời tiết, ngày lễ; X2 zone
make bronze silver gold
make publish SINCE=all
make handoff
make features train                           # DC7 rồi A2 (cần lịch sử từ 2021-12)
make sim-build
make sim crawl stream api forecast alerts-live
make dashboards
make health
```

Mỗi bước chạy lại an toàn, lỗi ở bước nào thì sửa rồi chạy tiếp từ bước đó. `make health` in
OK/FAIL cho từng thành phần: Elasticsearch, Kibana, Kafka (đủ topic `raw.*`), Silo (bucket),
Airflow (health + đủ 4 DAG, báo DAG đang tạm dừng), đồng hồ simulator, crawler (metrics trong 5
phút thật), speed layer (`realtime-zone-demand` trễ ≤ 2 giờ ảo), alias `zone-demand` khớp
`lambda-state` + API, dự báo (trễ ≤ 3 giờ ảo); exit code 1 nếu có FAIL. Khi simulator đã chạy
hết, độ trễ tính tới `SIM_END`.

Airflow trên localhost:8080 có các DAG `lambda_recompute`, `ml_forecast`, `ml_retrain`
và `maintenance`. Các DAG tạm dừng khi mới cài. Batch chỉ đánh giá model khi bật
`evaluate_model` trong cấu hình DAG run. Bật `ml_forecast` để chạy mỗi giờ ảo.
Khi chạy forecast bằng Airflow, dừng service `forecast` nếu trước đó đã bật service này.
Dùng `make recompute CUTOFF=2023-09-01T00:00:00` để trigger thủ công với cutoff
cụ thể hoặc bật lịch `lambda_recompute`. Với cutoff sau ngày bắt đầu giả lập, DAG kiểm
tra dữ liệu crawl trong C5 trước khi đổi alias. Theo dõi từng
task và số dòng của lần chạy qua `batch-runs`. B1 kiểm lại manifest trước khi chọn tháng lịch sử
cần xử lý tiếp. Cutoff lấy theo giờ simulator, trừ biên trễ cấu hình qua `BATCH_LATENESS`.

`make analytics START=2023-08-01 END=2023-09-01` tính xu hướng và phát hiện bất thường trên
dữ liệu batch. A5 cần tám tuần lịch sử trước ngày bắt đầu và dữ liệu thời tiết, ngày lễ từ
`make external`. Dùng `make alerts START=2023-09-01T00:00 END=2023-09-01T03:00` để chạy
S3 trên một khoảng đã phát hoặc `make alerts-live` để bật service theo giờ ảo. Kibana ở localhost:5601 và API ở localhost:8001.

### A7: tác động chính sách giá (`make policy`)

Difference-in-differences trên silver, ±26 tuần quanh ngày hiệu lực, chỉ số theo tuần; OLS sai số
chuẩn HC1, kiểm tra xu hướng song song bằng độ dốc chênh lệch giai đoạn trước. Kết quả:
`gold/a7_policy_did`, `gold/a7_policy_weekly`, alias ES `analytics-policy`.

| Chính sách | Nhóm xử lý / đối chứng | Chỉ số | DiD | 95% CI | p | Xu hướng song song (p) |
|---|---|---|---|---|---|---|
| Phụ phí congestion 2019-02-01 | đón và trả trong / ngoài Manhattan | số chuyến | -10.8% | [-16.2%, -4.9%] | 0.0004 | có (0.11) |
| | | giá TB | -$1.02 | [-1.36, -0.67] | <0.001 | có (0.12) |
| | | tốc độ TB | +0.38 mph | [-0.23, 0.99] | 0.22 | có (0.07) |
| Phí CBD 2025-01-05 | đón/trả trong 38 zone CBD / còn lại | — | chưa đủ dữ liệu | | | |

Đọc kết quả:
- Phụ phí 2019 đi kèm giảm khoảng 11% chuyến nội Manhattan so với nhóm đối chứng; tốc độ không đổi
  có ý nghĩa.
- "Giá TB" là `fare_amount` (chưa gồm phụ phí). DiD âm chủ yếu do giá nhóm đối chứng tăng ($24.7 lên
  $26.8, nhiều chuyến sân bay), giá nội Manhattan gần như đứng yên; không nên đọc là phụ phí làm giảm
  giá.
- Phí CBD cần dữ liệu 2024-07 → 2025-07 trong silver. Phần này thuộc 20% giả lập nên chỉ có khi
  crawler đã chạy tới đó; job tự báo `insufficient_data` thay vì ước lượng thiếu.
- Danh sách 38 zone CBD lấy từ dữ liệu: zone có trên 90% chuyến đón và trả bị thu
  `cbd_congestion_fee` (TLC 2025-03). Các zone vắt ngang đường 60 (Central Park, Lincoln Square,
  Upper East Side South) không tính.

### A9: thu nhập tài xế (`make earnings`)

(fare + tip) / phút có khách theo zone đón × giờ × loại ngày, cùng định nghĩa với gold
`earnings_zone_hour`, 8 tuần trước mốc cắt. Khoảng tin cậy 95% bằng bootstrap theo khối ngày (500
lần). Ô có dưới 30 chuyến hoặc dưới 5 ngày bị đánh dấu `reliable = false`. Kết quả:
`gold/a9_earnings_ci`, alias ES `analytics-earnings`.

- 2023-07-07 → 2023-09-01: 9,204 ô, 3,549 ô đáng tin; độ rộng khoảng tin cậy trung vị $0.115/phút.
- Ngày thường: JFK $1.78/phút, LaGuardia $1.79/phút, Midtown Center $1.30/phút.
- Giới hạn: chưa tính thời gian chờ khách hay xếp hàng sân bay, nên sân bay bị đánh giá cao; tip chỉ
  ghi nhận khi trả thẻ.

Khi cả hai phía cutoff đã có dữ liệu, `make check-lambda` so sánh alias `zone-demand` và API
`/demand` với từng index cụ thể quanh cutoff của stack đang chạy. Dùng `make reconcile` để đối
chiếu số chuyến crawler với ground truth của simulator theo nguồn và giờ.

### Test end-to-end Lambda (O7, `make test-lambda`)

Chạy trên một stack riêng nên không đụng stack dev: compose project `nyc-taxi-o7` (Silo, Kafka,
ES ở cổng 9400/9492/9420, volume riêng), simulator ở cổng 8420 với đồng hồ riêng (dùng chung
`dataset/sim_store`), crawler, S2/S4 và API (cổng 8421) chạy từ venv. Script nạp tháng 2023-08 từ
`dataset/sample/` (`make sample`) vào bronze, chạy 12 giờ ảo, gọi đúng các bước của DAG
`lambda_recompute` (cutoff 06:00), rồi kiểm tra:

- (a) alias và API khớp từng index quanh cutoff, phía batch khớp số đếm từ silver theo đúng định
  nghĩa B3;
- (b) silver mang đúng `final_version`/`final_status` của ground truth với mọi chuyến đã chốt
  trước lúc recompute (có bản sửa và bản huỷ đến muộn), không thiếu, không thừa chuyến;
- (c) handoff xoá real-time cũ hơn `cutoff - 7 ngày`, giữ phần trong hạn nhưng alias không phục
  vụ phần trước cutoff;
- (d) recompute thứ hai (cutoff 09:00) bị làm hỏng ở B4/O3 sau khi đã ghi một phần index: alias,
  `lambda-state` và kết quả API không đổi; chạy lại bước hỏng thì đổi sang cutoff mới, (a) và (b)
  vẫn đạt.

Kết quả trên dev (2026-12-15, khoảng 20 phút): 6/6 phần đạt; cutoff 06:00 khớp 478 ô zone-giờ
(6,889 chuyến), 6,774 chuyến đã chốt đúng phiên bản cuối (31 có bản sửa, 4 bị huỷ đến muộn);
publish lỗi sau 8/9 index mới mà alias, `lambda-state` và 368 dòng API không đổi; cutoff 09:00 khớp
849 ô (13,373 chuyến), 13,124 chuyến đúng phiên bản cuối (70 bản sửa, 10 huỷ).

Cần khoảng 8 GB RAM trống (mỗi job Spark giới hạn 4 GB, chờ đủ 4.5 GB trống mới chạy). Log và kết
quả (`result.json`) nằm trong `/tmp/o7-e2e-*`; stack test được dọn khi xong, `ARGS=--keep` để giữ
lại (dọn tay: `docker compose -p nyc-taxi-o7 down -v`). Exit code 1 nếu có phần FAIL.

`make eda START=2023-08 END=2023-08` chạy profiling PySpark và ghi kết quả xuống `gold/eda/`.
`make features START=2023-08-28 END=2023-09-01` ghi một phiên bản dataset zone × giờ ở
`ml/demand_zone_hour/`. Tập train, validation và test theo thời gian, với các nhãn vượt ranh
giới tập được bỏ trước khi ghi.

`make batch` chạy lần lượt silver, gold, publish và đổi alias ở chế độ chạy tay.
`make query` chạy thử Spark SQL trên dữ liệu gold. Có thể truyền file SQL và tên bảng thay
thế, ví dụ `make query SQL_FILE=/tmp/demand.sql TABLE=zone_hourly_demand`.

## Web quản lý cụm

Cụm là 3 VM cố định khai báo trong `conf/cluster.yaml`; không có đăng ký/gỡ máy qua web. Chạy
`make cluster-ui` trên `host` rồi mở [giao diện quản lý cụm](http://localhost:8010/) qua SSH tunnel:

```bash
ssh -N -L 8010:127.0.0.1:8010 host
```

Image `nyc-taxi-cluster-ui:dev` (FastAPI, paramiko) đọc `conf/cluster.yaml` từ repo mount chỉ đọc,
SSH bằng khoá `~/.ssh/taxi_cluster` tới host key đã pin trong `deploy/known_hosts` (tạo bởi
`scripts/cluster.sh push`). Không có database: log bật/tắt giữ trong bộ nhớ. Cổng web chỉ mở trên
loopback; đổi bằng `CLUSTER_UI_PORT`. Cách dựng cụm: [CLUSTER_PLAN.md](CLUSTER_PLAN.md).

## Spark Standalone trên master và máy phụ

Bản triển khai đầu tách Spark thành Compose riêng. Master và một worker dự
phòng chạy trên `host`. Máy phụ tham gia bằng worker Spark cùng phiên bản
Python và PySpark. Simulator, Kafka, Silo, Elasticsearch, Kibana, Airflow và
API tiếp tục dùng stack hiện tại.

### Chuẩn bị và chạy

1. Dùng Docker Linux trên hai máy. Chuẩn bị image ứng dụng từ cùng một bản
   code bằng `docker build -f docker/app/Dockerfile -t nyc-taxi-app:spark-4.3.0 .`.
   Có thể chuyển image đã build bằng `docker save` và `docker load`.
2. Trên master, chạy
   `venv/bin/python scripts/spark_cluster.py init --config /path/to/spark-defaults.conf`.
   Chuyển cùng file qua SSH tới thư mục riêng trên máy phụ. File chứa khóa RPC
   và khóa UI. Giữ quyền đọc cho tài khoản triển khai.
3. Tạo `.env.spark` cho mỗi máy theo mẫu cuối `.env.example`. Đặt
   `SPARK_CLUSTER_HOST` là IP nội bộ của máy đang chạy, `SPARK_CLUSTER_URL`
   trỏ đến master và `SPARK_CLUSTER_CONF` là đường dẫn tuyệt đối của file
   cấu hình chung. Có thể đặt cổng UI worker bằng `SPARK_WORKER_UI_PORT`.
4. Chạy `make spark-up` trên master và `make spark-worker` trên máy phụ.
   Dùng `SPARK_CLUSTER_ENV=/path/to/.env.spark` nếu file ở ngoài repo.
   Worker nhận giới hạn CPU và RAM qua Compose. RAM cấp executor phải thấp
   hơn trần container để còn chỗ cho JVM, Python và scratch.
5. Kiểm tra thành viên bằng `scripts/spark_cluster.py status --config <file>
   --master-ui http://<master-ip>:38080`. RPC yêu cầu xác thực và mã hóa.
   UI Spark cần token ký bằng khóa trong file cấu hình. REST submission tắt.


### Thêm và rút worker khi có job

- Chạy `make spark-smoke STAGE=join` trên master trong khi chỉ worker dự
  phòng đang chạy. Khi job đã bắt đầu, chạy `make spark-worker` trên máy phụ.
  Kết quả ghi app ID, số partition, checksum và hostname của executor.
- Chạy `make spark-smoke STAGE=drain` khi cả hai worker đang chạy. Khi
  máy phụ có executor, chạy lệnh dưới đây **trên máy phụ**:

```bash
python3 scripts/spark_cluster.py drain \
  --config /path/to/spark-defaults.conf \
  --master-ui http://<master-ip>:38080 \
  --worker-ui http://<worker-ip>:38081 \
  --container nyc-taxi-spark-worker-1
```

Chọn đúng cổng UI đã cấu hình. Lệnh gửi tín hiệu decommission của Spark,
đợi master đánh dấu worker đã rút và máy phụ hết executor/driver rồi dừng
container. Nếu hết thời gian chờ, container được giữ để hoàn tất công việc.
Khi có job đang chạy, lệnh từ chối rút worker cuối cùng. Khởi động lại bằng
`make spark-worker`.

### Smoke đọc dữ liệu dự án

Giữ Silo ở loopback trên master. Khi Silo dùng cổng 9000, có thể tạo SSH
reverse tunnel từ master sang máy phụ dành cho đợt thử:

```bash
ssh -N -o ExitOnForwardFailure=yes -R 127.0.0.1:9000:127.0.0.1:9000 <worker-ssh-alias>
```

Dùng endpoint `http://127.0.0.1:9000` trong file môi trường của driver.
`make spark-smoke MONTH=2023-08` đọc một file Bronze từ Silo, đối chiếu số
dòng với footer Parquet và in checksum của thống kê theo zone. Test chỉ đọc.
Spark scratch dùng tmpfs có trần dung lượng. Dữ liệu bền vẫn nằm trên Silo.
Có thể chạy job dự án bằng cùng service driver, ví dụ
`docker compose --env-file .env.spark -f docker/compose.spark.yaml --profile driver run --rm driver python -m taxi.jobs.b1_silver`.

### Điều phối batch trên hai máy

Khi bật overlay, B1 (Bronze → Silver) mặc định chạy trên Spark Standalone.
Đặt `BATCH_SPARK_JOBS=gold` để chuyển riêng B3 (Silver → Gold), hoặc
`BATCH_SPARK_JOBS=silver,gates,gold,publish` để chạy cả B1, DC6, B3 và B4 (mặc định
của cụm 3 node). Driver ở Airflow trên master và executor ở Spark worker; node1
không đủ RAM để chạy Spark local cạnh ES/Kibana/Kafka. Mỗi executor batch mặc định
có heap 2 GiB, chỉnh bằng `BATCH_SPARK_EXECUTOR_MEMORY` trong giới hạn
RAM của worker.

1. Hoàn tất bước chuẩn bị Spark và xác nhận tunnel Silo từ mỗi worker. Đặt
   Silo ở cùng cổng loopback trên master và worker. Airflow cũng truy cập
   simulator, Kafka và Elasticsearch qua các cổng publish trên master.
2. Chép `dataset/reference/taxi_zone_lookup.csv` lên
   `s3://<bucket>/reference/taxi_zone_lookup.csv` để cả hai worker đọc được.
   Ví dụ với S3 client đã cấu hình alias `dev`:

   ```bash
   mcli cp dataset/reference/taxi_zone_lookup.csv dev/taxi-data/reference/taxi_zone_lookup.csv
   ```

3. Cấp quyền đọc file `SPARK_CLUSTER_CONF` cho UID 50000 của image Airflow
   qua ACL trên master (`setfacl -m u:50000:r /path/to/spark-defaults.conf`).
   Giữ file trong thư mục riêng. File được mount read-only.
4. Chạy `make spark-airflow SPARK_CLUSTER_ENV=/path/to/.env.spark`. API
   Airflow vẫn bind loopback. Sau đó kích hoạt bằng
   `make recompute CUTOFF=2023-09-01` khi cutoff hợp lệ. Kiểm tra Spark
   master có application cho các bước đã chọn và kiểm DAG log còn lại.
   Để quay về Airflow local, chạy `make up-all`.

Có thể smoke B1/B3 với hai bucket QA chứa cùng file Bronze và CSV zone. Một
lượt dùng `SPARK_MASTER=local[2]` và một lượt dùng driver Standalone. Chạy
B1 và B3 với cùng tháng và cutoff trong từng bucket, sau đó đối chiếu
manifest Silver và toàn bộ hàng trong chín view Gold:

```bash
PYTHONPATH=src venv/bin/python scripts/verify_spark_batch.py <bucket-local> <bucket-spark> 2023-08
```

Smoke B4 và handoff bằng một Elasticsearch QA riêng để kiểm số document
và alias mà không đổi endpoint phục vụ của dự án.

[Spark Standalone](https://spark.apache.org/docs/latest/spark-standalone.html) · [Spark security](https://spark.apache.org/docs/latest/security.html)

[Airflow SparkSubmitOperator](https://airflow.apache.org/docs/apache-airflow-providers-apache-spark/stable/operators.html)


## Model A2 đang phục vụ (LightGBM)

```bash
make train MODEL=lightgbm UNTIL=2023-09-01
python -m taxi.jobs.ml_forecast --at 2023-09-02T10:00
```

`make train` đọc gold, silver và `reference/` rồi train trên 365 ngày,
chọn cấu hình trên 182 ngày tiếp theo, chấm holdout trên 92 ngày cuối.
Model lưu ở `models/lightgbm/<version>/` kèm metrics và phiên bản DC7.
Job chỉ promote khi trên cùng holdout, model mới không tệ hơn trung bình
4 tuần ở cả ba horizon và có WAPE trung bình thấp hơn model đang phục vụ.
Điểm của model đang phục vụ nằm ở `serving_metrics` trong `meta.json`;
`--force` bỏ qua điều kiện này. DAG `ml_retrain` mặc định train `lightgbm`, có thể đặt `ML_MODEL`.

O8 dựng feature bằng `taxi.ml.features` như lúc train. Số chuyến của hai
giờ gần nhất lấy từ `realtime-trips` theo luật công bố của nguồn, không
dùng số của giờ chưa công bố xong. Model không nạp hoặc không chạy được
thì O8 dùng baseline. Spark MLlib GBT (`make train-gbt`) vẫn dùng để thử
nghiệm và không phục vụ. Số liệu và lý do ở
[nhật ký thực nghiệm A2](A2_EXPERIMENTS.md#cấu-hình-đang-phục-vụ).

### O6: theo dõi sai số và tự train lại

Mỗi giờ ảo, sau khi chấm điểm, O8 tính WAPE h+1 gộp 24 giờ ảo gần nhất của model đang phục vụ
(cần ít nhất 12 giờ đã chấm). Ngưỡng bằng `ML_DRIFT_FACTOR` (mặc định 1.5) nhân WAPE h+1 trên
holdout lúc train; model hiện tại là 1.5 x 13.96% = 20.9%. Vượt ngưỡng thì:

- ghi cảnh báo vào ES `ml-drift-alerts` (K3 đọc index này);
- DAG `ml_forecast` kích hoạt `ml_retrain` qua `o6_drift_gate` và `o6_trigger_retrain`, tối đa
  một lần mỗi 24 giờ ảo cho mỗi model version. Model mới chỉ được promote nếu tốt hơn cả baseline
  lẫn model đang phục vụ trên cùng khoảng holdout.

Service `forecast` chạy ngoài Airflow nên chỉ ghi cảnh báo, không tự train lại và không đụng tới
`retrain_requested`. Muốn tự train lại thì phải bật DAG `ml_forecast` (mặc định tạm dừng).

Train LightGBM cần ít nhất 6 GB RAM (đo ngày 30/12/2026 trên một máy riêng), còn `MEM_AIRFLOW` trên cụm là 3 GB
nên `ml_retrain` nhiều khả năng bị OOM ở đó. Khi có cảnh báo, train trên host bằng
`make train UNTIL=<ngày cutoff của gold>`; không đặt `UNTIL` thì job train lại đúng khoảng dữ liệu cũ.

## Train thử GBT cho nhu cầu taxi

Chạy `make features` nếu Silo chưa có bộ DC7. Lệnh dưới đây train trên 12 tháng.

```bash
make train-gbt OUTPUT=/tmp/taxi-a2-pilot START=2021-12-01
```

`START` giới hạn khoảng train. Bỏ tham số này để dùng đủ các dòng train
đã chia trong DC7. Lượt thử dùng zone, lịch của giờ đích và trung bình cùng
giờ trong 4 tuần. Job loại các mốc bị lệch do đổi giờ mùa hè. Hai cách fit
GBT là dự đoán số chuyến trực tiếp và dự đoán phần chênh so với baseline.

Đọc `report.json` trong thư mục kết quả để so MAE và WAPE riêng cho từng
horizon. Thư mục cũng chứa bộ mã hóa zone và các model Spark ML. Báo cáo
dùng tập validation lịch sử. Đánh giá theo replay và chọn model phục vụ là
các bước riêng.

### Tối ưu dự báo theo mùa vụ

Chạy hai lệnh theo thứ tự để thử trung vị cùng giờ trong 8 tuần và GBT
học phần chênh. Lượt `tune` chỉ đọc dữ liệu trước 01/06/2023. Lượt
`validate` dùng trọng số đã lưu và chấm dữ liệu từ tháng 06 đến hết tháng
08/2023.

```bash
PYTHONPATH=src SPARK_MASTER='local[4]' SPARK_DRIVER_MEMORY=7g venv/bin/python \
  -m taxi.jobs.ml_tune_weekly tune --output /tmp/a2-weekly-tune
PYTHONPATH=src SPARK_MASTER='local[4]' SPARK_DRIVER_MEMORY=7g venv/bin/python \
  -m taxi.jobs.ml_tune_weekly validate --tuning-dir /tmp/a2-weekly-tune --output /tmp/a2-weekly-val
```

Mở `report.json` để xem MAE, WAPE và trọng số GBT đã chọn. Cả hai lệnh
nằm trước mốc bắt đầu replay và lưu kết quả riêng. Xem
[nhật ký thực nghiệm A2](A2_EXPERIMENTS.md) để đối chiếu thay đổi và điểm
của mỗi lượt.

## Dashboard Kibana (K0–K8)

Cách đọc từng biểu đồ: [KIBANA_GUIDE.md](KIBANA_GUIDE.md).

Dashboard được viết dưới dạng code trong `scripts/kibana_sync.py`. Script sinh
`kibana/taxi.ndjson` gồm data view, visualization Vega/markdown, saved search và
dashboard, rồi import qua saved objects API (ghi đè các object `nyc-taxi-*`).

```bash
venv/bin/python scripts/kibana_sync.py generate   # sinh kibana/taxi.ndjson
make dashboards                                   # import vào Kibana
# chụp ảnh cho báo cáo; cần venv riêng có playwright + pillow
python3 -m venv .venv && .venv/bin/pip install playwright pillow requests
.venv/bin/python -m playwright install chromium
.venv/bin/python scripts/kibana_sync.py screenshot   # ghi docs/figures/dashboards/k*.png
```

Lệnh `screenshot` mở từng dashboard với khoảng thời gian từ 2016 tới nay. Lệnh
trả exit code 1 nếu có panel báo lỗi.

| Dashboard | Nội dung chính | Ảnh |
|---|---|---|
| K0 Dữ liệu & 3V | Chuyến theo tháng tách batch/real-time, bản ghi theo nguồn, throughput micro-batch, heatmap cờ DQ × tháng, cờ DQ theo nguồn trong 24 giờ dataset gần nhất, đồng hồ giả lập | [k0](figures/dashboards/k0.png) |
| K1 Thị trường & chính sách | Chuyến so với cùng tháng 2019, doanh thu, giá TB theo tháng có vạch sự kiện; heatmap giờ × thứ; mùa vụ; thị phần hãng; bản đồ zone; đường Lorenz; tỷ trọng borough theo năm | [k1](figures/dashboards/k1.png) |
| K2 Real-time | Bản đồ lượt đón và top zone đón/trả trong 3 giờ dataset gần nhất, cảnh báo S3, độ trễ pipeline; tự làm mới 10 s | [k2](figures/dashboards/k2.png) |
| K3 Điều phối & dự báo | Bản đồ thiếu xe giờ tới, Top 10 zone kèm lý do, dự báo so với thực tế, precision@10, WAPE, drift O6 | [k3](figures/dashboards/k3.png) |
| K4 Crawler & nguồn | Throughput, lỗi 429/5xx/mạng, độ trễ crawl, backlog catch-up, DLQ, sửa/huỷ C7, đối soát C5, khoảng mất | [k4](figures/dashboards/k4.png) |
| K5 Lambda & pipeline | Các lần chạy batch, `batch_cutoff` và index đang phục vụ, chuyến quanh cutoff theo tầng, cổng DQ DC6 | [k5](figures/dashboards/k5.png) |
| K6 Tài xế & tip | $/phút borough × giờ, sân bay so với nơi khác, top ô thu nhập chắc chắn, tốc độ và tip % theo giờ, tỷ lệ không tip theo borough | [k6](figures/dashboards/k6.png) |
| K7 Gian lận & bất thường | Chuyến nghi vấn theo số luật vi phạm, phân bố theo zone/giờ, lịch ngày bất thường A5, cảnh báo S3 | [k7](figures/dashboards/k7.png) |
| K8 Nền tảng | Quy ước chung, bảng mốc sự kiện, nhãn nguyên nhân trong `events`, Discover chuyến bị gắn cờ | [k8](figures/dashboards/k8.png) |

Quy ước:

- Mọi mốc thời gian hiển thị là giờ trong dataset, múi giờ New York (lệnh `import`
  đặt `dateFormat:tz`). Riêng bộ lọc thời gian của index real-time dùng
  `processed_at` (giờ thật) để "15 phút gần nhất" có nghĩa.
- Mỗi nguồn và hãng có màu cố định. Tiêu đề panel ghi đơn vị. Phần mô tả panel
  ghi câu hỏi và index.
- Bản đồ vẽ điểm tại tâm zone lấy từ index `zones` (X2). Nền là
  Elastic Maps Service nên trình duyệt cần internet. Vega-Lite `lookup` cũng lỗi trong Kibana, nên các
  panel cần ghép với `zones` viết bằng Vega.
- Vạch sự kiện (phí congestion 2019-02, COVID 2020-03, tăng cước 2022-12-19,
  mốc 80/20, phí CBD 2025-01-05) được khai báo trong `EVENTS`. Index `events`
  hiện chỉ chứa ngày bất thường của A5.

Phần chưa có dữ liệu:

- Dung lượng theo tháng, timeline phiên bản schema và phân phối
  `gold/eda/distributions` chưa được ghi vào ES.
- So sánh batch với stream (N4), điểm gian lận A3 (`ml-fraud-scores`) và
  index `trips-sample` chưa có job sinh ra. K8 dùng `realtime-trips` để
  drill-down.
- Lý do điều xe được suy ra từ các trường của A4. Index chưa có cờ thời tiết
  hay ngày bất thường.

## V2 · Spark SQL trên Silver và Gold

Mở [notebook V2](../notebooks/sql/V2.ipynb) để xem 15 câu hỏi và kết quả đã lưu. Mỗi ô SQL độc lập sau khi chạy ô khởi tạo. Các view tạm chỉ tồn tại trong SparkSession hiện tại.

### Chạy lại

Từ thư mục gốc, dùng môi trường Python có PySpark, Java và các phụ thuộc của dự án. Trong PowerShell trên máy phát triển đã có dữ liệu cục bộ, chạy lệnh sau trước khi mở Jupyter từ cùng phiên terminal.

~~~powershell
$env:PYTHONPATH = (Resolve-Path src).Path
$env:V2_ROOT = (Resolve-Path venv/tv1/v2).Path
python -m taxi.jobs.query_sql --root "$env:V2_ROOT" --table daily_kpi --sql "SELECT count(*) AS days, sum(trips) AS trips FROM daily_kpi"
~~~

Nếu dùng Silo, để trống V2_ROOT, bỏ --root và cấu hình MINIO_ENDPOINT cùng thông tin truy cập của dự án. Chạy B1 và B3 trước để có silver/trips_clean, gold/daily_kpi và gold/monthly_trend. Dùng cùng cutoff khi đối chiếu. Có thể lặp --table để đăng ký thêm bảng và dùng --file để đọc SQL từ file.

### Tái tạo bộ dữ liệu minh họa

Bộ Parquet cục bộ nằm ngoài Git. Để dựng lại trên máy khác, chạy đoạn sau trong môi trường Spark của dự án từ thư mục gốc, với file Yellow Taxi tháng 8/2023. Chọn thư mục đầu ra mới. Spark sẽ báo lỗi nếu đường dẫn bảng đã tồn tại.

~~~python
from pathlib import Path
from spark_session import build_spark_session
from taxi.jobs import b1_silver as b1, b3_gold as b3

root = Path("venv/tv1/v2").resolve()
path = Path("dataset/parquet/2023/08/yellow_tripdata_2023-08.parquet").resolve()
spark = build_spark_session(
    "V2-local",
    master="local[2]",
    packages=None,
    extra_configs={"spark.sql.shuffle.partitions": "16"},
)
try:
    raw = b1.read_trip_file(spark, path.as_uri(), with_time_flags=True)
    clean, _ = b1.process_frame(raw, b1.load_rules())
    silver = (root / "silver/trips_clean").as_uri()
    clean.where("pickup_datetime >= '2023-08-01' AND pickup_datetime < '2023-09-01'").write.parquet(
        silver
    )
    sums = b3.kpi_sums(spark.read.parquet(silver)).cache()
    b3.daily_kpi(sums).write.parquet((root / "gold/daily_kpi").as_uri())
    b3.monthly_trend(sums).write.parquet((root / "gold/monthly_trend").as_uri())
finally:
    spark.stop()
~~~

### Đối chiếu

File tháng 8 cho 2.824.175 dòng Silver có giờ đón trong tháng theo giờ New York. Trong đó 2.769.797 dòng đạt điều kiện is_valid_demand. Truy vấn 15 ưu tiên hiển thị ngày thiếu và ngày chênh lệch lớn nhất. Cả 31 ngày đều khớp với Gold. Nếu dùng nhiều file tháng, kết quả có thể thay đổi vì một chuyến có thể nằm trong file khác tháng đón.

Đơn vị đếm phụ thuộc mục đích. Doanh thu dùng total_amount trên dòng hợp lệ về giá. Tốc độ dùng tổng dặm chia tổng giờ. Một chuyến có thể mang nhiều cờ chất lượng. Kết quả này chỉ mô tả dữ liệu batch, chưa ghép luồng thời gian thực.
