"""Tạo báo cáo E2 ngoại tuyến từ ba bảng Parquet đã tải về máy."""

import argparse
import json
from pathlib import Path

import pyarrow.parquet as pq


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    data = {
        name: pq.read_table(args.folder / name).to_pylist()
        for name in ("distributions", "thresholds", "error_clusters")
    }
    payload = json.dumps(data, allow_nan=False).replace("<", r"\u003c")
    template = Path(__file__).with_suffix(".html").read_text(encoding="utf8")
    args.output.write_text(template.replace("/*DATA*/", payload), encoding="utf8")


if __name__ == "__main__":
    main()
