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
make bronze START=2023-06   # dữ liệu mẫu cho máy yếu (R5): chỉ 3 tháng cuối
```

Phần giả lập (`SIM_START` → `SIM_END`) **không** nạp vào bronze; simulator đọc trực tiếp từ
`dataset/parquet/`. `.env.example` mặc định giả lập 1 tuần (`SIM_END=2023-09-08`); đặt
`SIM_END=2026-10-01` để chạy đủ 20%.

## 4. Batch layer (B1, B3, B4)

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
- **B4** (`taxi.jobs.b4_publish`): ghi vào index mới `batch-<view>-r<run_id>`, kiểm số document = số
  dòng gold rồi mới đổi alias `batch-<view>` trong một lệnh `_aliases`; giữ 2 phiên bản, xoá bản cũ
  hơn; ghi `batch-runs`. View lớn (`zone_hourly_demand`, `od_daily`) mặc định chỉ đẩy 12 tháng trước
  cutoff (`SINCE=all` để đẩy hết, hoặc `SINCE=YYYY-MM-DD`).

Quy ước document ES (speed layer dùng giống hệt): `zone_id`, `borough`, `zone_name`, `window_start` /
`window_end` ISO-8601 kèm offset New York, `grain` (`1h`/`1d`), `layer`, `run_id`, `batch_cutoff`, chỉ
số `pickups`, `dropoffs`, `revenue`, `avg_fare`, `avg_distance`, `avg_duration_min`.

## 5. Kiểm tra code

```bash
make lint   # ruff check + ruff format --check (PEP 8, dòng ≤ 100 ký tự)
make test   # pytest
```
