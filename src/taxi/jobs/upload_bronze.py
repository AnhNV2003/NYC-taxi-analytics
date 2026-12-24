"""R3: nạp parquet lịch sử (trước SIM_START) vào `bronze/historical/` trên Silo.

Bronze chỉ ghi thêm. Kiểm tra kích thước mọi file. Dùng --verify-all để băm cả file đã có.
"""

from __future__ import annotations

import argparse
import hashlib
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


def sha256(store: fs.FileSystem, path: str) -> str:
    """Đọc từng khối để không cần giữ cả file trong RAM."""
    digest = hashlib.sha256()
    with store.open_input_stream(path, compression=None) as stream:
        while block := stream.read(4 * 1024 * 1024):
            digest.update(block)
    return digest.hexdigest()


def upload(periods: list[str], s3: fs.FileSystem, *, verify_all: bool = False) -> tuple[int, int]:
    if set(periods).difference(months(HISTORICAL_START, SIM_START)):
        raise ValueError("Chỉ nạp các tháng lịch sử trước SIM_START")
    local = fs.LocalFileSystem()
    uploaded = skipped = 0
    total_bytes = 0
    for period in periods:
        year, month = period.split("-")
        src = DATASET_DIR / year / month / f"yellow_tripdata_{period}.parquet"
        if not src.is_file():
            raise FileNotFoundError(f"Thiếu file {src}; chạy src/install_dataset.py trước")
        dst = historical_key(period)
        info = s3.get_file_info(dst)
        new = info.type == fs.FileType.NotFound
        size = src.stat().st_size
        if new:
            fs.copy_files(str(src), dst, source_filesystem=local, destination_filesystem=s3)
            info = s3.get_file_info(dst)
        if info.type != fs.FileType.File or info.size != size:
            raise RuntimeError(f"{dst}: kích thước không khớp ({info.size} != {size})")
        if not new and not verify_all:
            skipped += 1
            total_bytes += size
            print(f"Đã có {dst}: {size} byte", flush=True)
            continue
        expected = sha256(local, str(src))
        actual = sha256(s3, dst)
        if actual != expected:
            raise RuntimeError(f"{dst}: SHA-256 không khớp (Silo={actual}, local={expected})")
        if new:
            uploaded += 1
        else:
            skipped += 1
        total_bytes += size
        status = "Đã nạp" if new else "Đã có"
        print(f"{status} {dst}: {size} byte, SHA-256={actual}", flush=True)
    print(f"Đã xác minh {uploaded + skipped} file, {total_bytes} byte")
    return uploaded, skipped


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", default=HISTORICAL_START[:7], help="Tháng đầu, YYYY-MM")
    parser.add_argument(
        "--end", default=SIM_START[:7], help="Tháng kết thúc (không gồm), mặc định SIM_START"
    )
    parser.add_argument("--verify-all", action="store_true", help="Đối chiếu SHA-256 cả file đã có")
    args = parser.parse_args()
    valid = months(HISTORICAL_START, SIM_START)
    if args.start not in valid or args.end not in [*valid, SIM_START[:7]] or args.start >= args.end:
        parser.error(f"Cần {HISTORICAL_START[:7]} <= start < end <= {SIM_START[:7]} (YYYY-MM)")
    periods = months(args.start, args.end)
    uploaded, skipped = upload(periods, object_store(), verify_all=args.verify_all)
    print(f"done: {uploaded} uploaded, {skipped} skipped, {len(periods)} months")
    return 0


if __name__ == "__main__":
    sys.exit(main())
