"""R3: nạp parquet lịch sử (trước SIM_START) vào `bronze/historical/` trên Silo.

Bronze chỉ ghi thêm: file đã có cùng kích thước thì bỏ qua; khác kích thước thì báo lỗi.
"""

from __future__ import annotations

import argparse
import sys

from pyarrow import fs

from project_config import DATASET_DIR, HISTORICAL_START, SIM_START
from taxi.storage import historical_key, object_store


def months(start: str, end_exclusive: str) -> list[str]:
    """Danh sách YYYY-MM trong [start, end) (nhận YYYY-MM hoặc YYYY-MM-DD)."""
    y, m = map(int, start[:7].split("-"))
    ey, em = map(int, end_exclusive[:7].split("-"))
    out = []
    while (y, m) < (ey, em):
        out.append(f"{y:04d}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def upload(periods: list[str], s3: fs.S3FileSystem) -> tuple[int, int]:
    local = fs.LocalFileSystem()
    uploaded = skipped = 0
    for period in periods:
        year, month = period.split("-")
        src = DATASET_DIR / year / month / f"yellow_tripdata_{period}.parquet"
        if not src.is_file():
            raise FileNotFoundError(f"Thiếu file {src}; chạy src/install_dataset.py trước")
        dst = historical_key(period)
        info = s3.get_file_info(dst)
        if info.type == fs.FileType.File:
            if info.size == src.stat().st_size:
                skipped += 1
                continue
            raise RuntimeError(f"{dst} đã tồn tại với kích thước khác; bronze không được ghi đè")
        fs.copy_files(str(src), dst, source_filesystem=local, destination_filesystem=s3)
        uploaded += 1
        print(f"uploaded {period} -> {dst}", flush=True)
    return uploaded, skipped


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", default=HISTORICAL_START[:7], help="Tháng đầu, YYYY-MM")
    parser.add_argument(
        "--end", default=SIM_START[:7], help="Tháng kết thúc (không gồm), mặc định SIM_START"
    )
    args = parser.parse_args()
    if args.end > SIM_START[:7]:
        parser.error("bronze/historical chỉ chứa phần lịch sử (trước SIM_START)")
    periods = months(args.start, args.end)
    uploaded, skipped = upload(periods, object_store())
    print(f"done: {uploaded} uploaded, {skipped} skipped, {len(periods)} months")
    return 0


if __name__ == "__main__":
    sys.exit(main())
