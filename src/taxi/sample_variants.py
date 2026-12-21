"""R5: tạo bộ dữ liệu mẫu TV1 từ các file Yellow Taxi của NYC TLC."""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.compute as pc
import pyarrow.parquet as pq
import requests

from install_dataset import TLC_BASE_URL, download_file
from project_config import DATASET_DIR, PROJECT_ROOT

HISTORY = ("2023-06", "2023-07", "2023-08")
SIMULATION = "2023-09"
START, END = datetime(2023, 9, 1), datetime(2023, 9, 8)
# Tháng đầu của 16 giai đoạn liên tiếp, gồm 9 cấu trúc cột khác nhau.
PERIODS = (
    "2016-01",
    "2018-01",
    "2018-02",
    "2018-06",
    "2018-07",
    "2018-09",
    "2018-10",
    "2018-11",
    "2018-12",
    "2019-01",
    "2020-08",
    "2020-10",
    "2020-11",
    "2023-02",
    "2025-01",
    "2026-06",
)
SAMPLE_ROWS = 1000


def relative_path(period: str) -> Path:
    return Path(period[:4], period[5:], f"yellow_tripdata_{period}.parquet")


def checksum(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def extract(source: Path, dest: Path, group: str) -> None:
    with pq.ParquetFile(source) as parquet:
        schema = parquet.schema_arrow
        if not parquet.metadata.num_rows or "tpep_pickup_datetime" not in schema.names:
            raise ValueError(f"File rỗng hoặc thiếu thời gian đón khách: {source}")
        if group == "schema_variants":
            batch = next(parquet.iter_batches(batch_size=SAMPLE_ROWS))
            with pq.ParquetWriter(dest, schema, compression="zstd") as writer:
                writer.write_batch(batch)
            return
    if group == "historical":
        shutil.copyfile(source, dest)
    else:
        # Giữ vị trí trong tháng gốc để simulator tạo cùng trip_uid sau khi lọc.
        name = "tpep_pickup_datetime"
        pickup = pq.read_table(source, columns=[name])[name]
        rows = pc.indices_nonzero(pc.and_(pc.greater_equal(pickup, START), pc.less(pickup, END)))
        if not len(rows):
            raise ValueError(f"Không có chuyến trong tuần giả lập: {source}")
        table = pq.read_table(source, filters=[(name, ">=", START), (name, "<", END)])
        table = table.append_column("_tlc_source_row", rows.cast("int64"))
        pq.write_table(table, dest, compression="zstd")


def build_sample(source: Path, output: Path, *, offline: bool = False) -> dict:
    source, output = source.resolve(), output.resolve()
    if source.is_relative_to(output) or output.is_relative_to(source):
        raise ValueError("Thư mục nguồn và mẫu phải tách biệt")
    output.mkdir(parents=True, exist_ok=True)
    manifest = output / "manifest.json"
    progress = output / ".partial.json"
    previous = {}
    for path in (manifest, progress):
        if path.exists():
            previous.update(json.loads(path.read_text(encoding="utf8"))["files"])
    files = {}
    groups = {"historical": HISTORY, "simulation": (SIMULATION,), "schema_variants": PERIODS}
    with requests.Session() as session, TemporaryDirectory(dir=output) as tmp:
        for group, periods in groups.items():
            for period in periods:
                rel = relative_path(period)
                original = source / rel
                dest = output / group / rel
                key = dest.relative_to(output).as_posix()
                cached = previous.get(key)
                if (
                    not original.exists()
                    and cached
                    and dest.is_file()
                    and checksum(dest) == cached["sha256"]
                ):
                    files[key] = cached
                    continue
                if not original.exists():
                    if offline:
                        raise FileNotFoundError(f"Thiếu dữ liệu tháng {period}: {original}")
                    # Chỉ giữ file tải về của một tháng trong lúc trích mẫu.
                    original = Path(tmp) / rel.name
                    print(f"Tải {rel.name}", flush=True)
                    if not download_file(session, f"{TLC_BASE_URL}/{rel.name}", original):
                        raise RuntimeError(f"Tải thất bại: {rel.name}")
                staged = Path(tmp) / "sample.parquet"
                extract(original, staged, group)
                with pq.ParquetFile(staged) as parquet:
                    rows = parquet.metadata.num_rows
                    columns = len(parquet.schema_arrow)
                files[key] = dict(rows=rows, columns=columns, sha256=checksum(staged))
                dest.parent.mkdir(parents=True, exist_ok=True)
                staged.replace(dest)
                if original.parent == Path(tmp):
                    original.unlink()
                    # Lưu tiến độ từng tháng để tiếp tục sau khi mất kết nối.
                    checkpoint = Path(tmp) / "progress.json"
                    checkpoint.write_text(json.dumps({"files": previous | files}), encoding="utf8")
                    checkpoint.replace(progress)
                print(f"{key}: {rows:,} dòng", flush=True)
        result = {"files": files}
        temp = Path(tmp) / "manifest.json"
        temp.write_text(json.dumps(result, indent=2) + "\n", encoding="utf8", newline="\n")
        temp.replace(manifest)
        progress.unlink(missing_ok=True)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--offline", action="store_true", help="Không tải dữ liệu còn thiếu")
    args = parser.parse_args()
    result = build_sample(DATASET_DIR, PROJECT_ROOT / "dataset/sample-tv1", offline=args.offline)
    print(f"Đã tạo {len(result['files'])} file trong dataset/sample-tv1")


if __name__ == "__main__":
    main()
