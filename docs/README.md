# Hướng dẫn môi trường

Tài liệu này mô tả cách dựng môi trường và các script **đang có** trong repo. Mục tiêu, phạm vi và
feature của project nằm ở các tài liệu chính:

- [`REQUIREMENTS.md`](REQUIREMENTS.md): requirements, phạm vi, danh sách feature, critical path.
- [`ASSIGNMENTS.md`](ASSIGNMENTS.md): việc cụ thể của từng thành viên.
- [`DATA_INSIGHTS.md`](DATA_INSIGHTS.md): kết quả khám phá dữ liệu (EDA v1).

Dev stack một máy (`docker/compose.dev.yaml`, feature R2) và cấu hình cụm nhiều máy (M2) chưa có. Khi
có, phần hướng dẫn tương ứng sẽ được cập nhật ở đây.

## 1. Cài đặt

### Python

```bash
python3.12 -m venv venv
venv/bin/pip install -r requirements-dev.txt
```

### File cấu hình `.env`

```bash
cp .env.example .env
```

Sửa host, MinIO endpoint và credential cho đúng môi trường. File này được Python scripts, shell scripts
và Docker Compose đọc chung; `.env` bị git-ignore, không commit.

### Java

PySpark 4.0.1 yêu cầu Java 17+. Khi chạy script từ terminal:

```bash
export JAVA_HOME=$HOME/.local/share/jdks/temurin-21
```

Lần đầu chạy Spark, các package (`hadoop-aws`…) được tải tự động vào `~/.ivy2` (khoảng 500 MB).

## 2. Dữ liệu

### Reference data (taxi zone lookup)

```bash
PYTHONPATH=src venv/bin/python src/download_reference_data.py
```

### Tải taxi parquet về local (nếu chưa có)

Tải yellow taxi từ `2016-01` đến tháng mới nhất TLC đã công bố (khoảng 9.6 GB cho
2016-01 → 2026-09) vào `dataset/parquet/YYYY/MM/`:

```bash
PYTHONPATH=src venv/bin/python src/install_dataset.py
```

- Giới hạn khoảng thời gian: `--start 2020-01 --end 2024-12`.
- Chạy lại an toàn: file đã tải xong được bỏ qua; file tải dở (`.part`) không bao giờ bị
  coi là hoàn tất. Script trả exit code 1 nếu còn file lỗi, chạy lại để tải tiếp.
- Mạng nội bộ có proxy chặn CDN của TLC (`d37ci6vzurychx.cloudfront.net`) sẽ trả 403.

### Upload raw data lên MinIO

```bash
bash src/upload_to_minio.sh
```

## 3. Code hiện có

Code trong `src/` kế thừa từ project benchmark trước đó. Phần hạ tầng được tận dụng và sửa dần cho các
feature mới; phần benchmark là legacy, sẽ được thay thế hoặc xoá ở feature L1.

| File | Trạng thái | Ghi chú |
|---|---|---|
| `spark_session.py`, `project_config.py`, `common.sh`, `cli.py` | Tái sử dụng | Tạo Spark session với MinIO (S3A), đọc cấu hình từ `.env` |
| `install_dataset.py` | Tái sử dụng | Tải dữ liệu TLC |
| `download_reference_data.py` | Tái sử dụng | Bảng zone lookup CSV (đầu vào cho X2, B5) |
| `upload_to_minio.py`, `upload_to_minio.sh` | Tái sử dụng | Đầu vào cho R3 (nạp bronze) |
| `check_null_ratios.py`, `inspect_minio_parquet.py` | Tiện ích | Kiểm tra nhanh dữ liệu trên MinIO |
| `trajectory_utils.py` | Legacy | Chuẩn hoá schema kiểu cũ; R1 thay thế |
| `benchmark_definitions.py`, `run_benchmark.*`, `prepare_benchmark_datasets.*`, `build_notebook_cache.*` | Legacy | Benchmark format/partition/bucketing/join; xoá ở L1 |
| `notebooks/`, `results/` | Legacy | Notebook và kết quả benchmark; xoá ở L1 |
| `docker/docker-compose*.yaml` | Legacy | Cụm Spark standalone + MinIO của project cũ; R2 và M2 thay thế |

## 4. Kiểm tra code

```bash
venv/bin/ruff check . && venv/bin/ruff format --check .
venv/bin/pytest
```
