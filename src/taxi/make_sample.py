"""R5: tạo bộ dữ liệu mẫu `dataset/sample/` dùng chung cho dev.

- `parquet/YYYY/MM/`: lịch sử 3 tháng (mặc định 2023-06 → 2023-08) chép nguyên file, và tháng đầu
  giả lập chỉ giữ chuyến đón trước `--sim-end` (mặc định 1 tuần). Cùng layout với `dataset/parquet/`
  nên dùng được ngay: `DATASET_DIR=dataset/sample/parquet make bronze` / `make sim-build`.
- `schema/`: mỗi phiên bản schema TLC một file (tháng đầu tiên có schema đó), chỉ giữ `--rows` dòng
  đầu, schema giữ nguyên để test R1 (`read_trip_file`).
- `manifest.json`: danh sách file, số dòng, nhóm schema.

Chạy: `make sample` (chạy lại an toàn: file đã có cùng kích thước thì bỏ qua).
"""

from __future__ import annotations

import argparse
import json
import shutil
from datetime import datetime
from itertools import islice
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from project_config import DATASET_DIR, PROJECT_ROOT, SIM_START
from taxi.sample_variants import PERIODS as PERIODS
from taxi.sample_variants import SAMPLE_ROWS as SAMPLE_ROWS
from taxi.sample_variants import build_sample as build_sample
from taxi.sample_variants import checksum as checksum
from taxi.sample_variants import relative_path as relative_path

PICKUP = "tpep_pickup_datetime"


def month_range(start: str, end: str) -> list[str]:
    """['YYYY-MM', ...] từ start tới end (gồm cả end)."""
    year, month = map(int, start.split("-"))
    out = []
    while f"{year:04d}-{month:02d}" <= end:
        out.append(f"{year:04d}-{month:02d}")
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)
    return out


def trip_file(root: Path, period: str) -> Path:
    year, month = period.split("-")
    return root / year / month / f"yellow_tripdata_{period}.parquet"


def schema_key(path: Path) -> str:
    """Định danh phiên bản schema: tên cột (không phân biệt hoa thường) + kiểu."""
    schema = pq.read_schema(path)
    return ";".join(f"{f.name.lower()}:{f.type}" for f in schema)


def schema_groups(root: Path) -> dict[str, list[str]]:
    """{schema_key: [tháng...]} cho mọi file trong `root`, theo thứ tự tháng."""
    groups: dict[str, list[str]] = {}
    for path in sorted(root.glob("*/*/yellow_tripdata_*.parquet")):
        groups.setdefault(schema_key(path), []).append(path.stem.rsplit("_", 1)[-1])
    return groups


def copy_file(src: Path, dest: Path) -> bool:
    """Chép nguyên file; bỏ qua nếu đích đã có cùng kích thước."""
    if dest.is_file() and dest.stat().st_size == src.stat().st_size:
        return False
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(".part")
    shutil.copyfile(src, tmp)
    tmp.replace(dest)
    return True


def write_head(src: Path, dest: Path, rows: int) -> int:
    """Ghi `rows` dòng đầu của src, giữ nguyên schema."""
    parquet = pq.ParquetFile(src)
    batches = list(islice(parquet.iter_batches(batch_size=rows), 1))
    table = pa.Table.from_batches(batches, schema=parquet.schema_arrow)
    dest.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, dest, compression="zstd")
    return table.num_rows


def write_until(src: Path, dest: Path, end: datetime) -> int:
    """Giữ các chuyến đón trước `end` (giờ New York, như dữ liệu gốc), giữ nguyên schema."""
    table = pq.read_table(src)
    keep = table.filter(pc.less(table[PICKUP], pa.scalar(end, table.schema.field(PICKUP).type)))
    dest.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(keep, dest, compression="zstd")
    return keep.num_rows


def build(
    source: Path, out: Path, history: list[str], sim_month: str, sim_end: datetime, rows: int
) -> dict:
    manifest: dict = {"history": {}, "simulation": {}, "schema": {}}
    for period in history:
        src = trip_file(source, period)
        if not src.is_file():
            raise FileNotFoundError(f"Thiếu {src}; chạy src/install_dataset.py trước")
        copy_file(src, trip_file(out / "parquet", period))
        manifest["history"][period] = pq.ParquetFile(src).metadata.num_rows
    sim_dest = trip_file(out / "parquet", sim_month)
    n = write_until(trip_file(source, sim_month), sim_dest, sim_end)
    manifest["simulation"] = {"month": sim_month, "until": sim_end.isoformat(), "rows": n}
    for key, periods in schema_groups(source).items():
        first = periods[0]
        dest = out / "schema" / f"yellow_tripdata_{first}.parquet"
        manifest["schema"][first] = {
            "rows": write_head(trip_file(source, first), dest, rows),
            "months": len(periods),
            "last_month": periods[-1],
            "columns": key,
        }
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=PROJECT_ROOT / "dataset" / "sample")
    parser.add_argument("--history-start", default="2023-06")
    parser.add_argument("--history-end", default="2023-08")
    parser.add_argument("--sim-end", default="2023-09-08", help="Giữ chuyến đón trước mốc này")
    parser.add_argument("--rows", type=int, default=20_000, help="Số dòng mỗi file schema")
    args = parser.parse_args()
    sim_end = datetime.fromisoformat(args.sim_end)
    manifest = build(
        DATASET_DIR,
        args.out,
        month_range(args.history_start, args.history_end),
        SIM_START[:7],
        sim_end,
        args.rows,
    )
    size = sum(p.stat().st_size for p in args.out.rglob("*.parquet")) / 2**20
    print(
        f"{args.out}: {len(manifest['history'])} tháng lịch sử,"
        f" {manifest['simulation']['rows']:,} chuyến giả lập,"
        f" {len(manifest['schema'])} phiên bản schema, {size:.0f} MB"
    )


if __name__ == "__main__":
    main()
