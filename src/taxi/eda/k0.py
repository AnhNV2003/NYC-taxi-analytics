"""K0: đưa số liệu tổng hợp lên Elasticsearch, không gửi chuyến thô."""

import argparse
import calendar
import json
from collections import Counter
from pathlib import Path

import pyarrow.parquet as pq
from elasticsearch import helpers

from project_config import DATASET_DIR, PROJECT_ROOT
from simulator.config import load_config
from taxi import es
from taxi.columns import canonical_name

INDEX = "taxi-k0-eda"
MEASURES = {
    "trip_distance": "Dặm",
    "fare_amount": "Cước ($)",
    "trip_duration_min": "Phút",
    "avg_speed_mph": "Tốc độ (mph)",
    "passenger_count": "Số khách",
}
MAPPING = {
    "dynamic": "strict",
    "properties": {
        "month": {"type": "date"},
        "value": {"type": "double"},
        "position": {"type": "integer"},
        **{
            k: {"type": "keyword"} for k in ("kind", "label", "source", "stage", "vendor", "detail")
        },
    },
}


def record(period, kind, label, value, **fields):
    return dict(month=period + "-01", kind=kind, label=label, value=value, **fields)


def schema_timeline(folder):
    """Giai đoạn bắt đầu khi cấu trúc đổi, kể cả khi cấu trúc cũ quay lại."""
    seen = {}
    previous = None
    seq = 0
    for path in sorted(folder.rglob("yellow_tripdata_????-??.parquet")):
        schema = pq.ParquetFile(path).schema_arrow
        signature = tuple((field.name, str(field.type)) for field in schema)
        if signature == previous:
            continue
        previous = signature
        seq += 1
        code = seen.setdefault(signature, len(seen) + 1)
        yield record(
            path.stem[-7:],
            "schema",
            f"V{seq:02}",
            len(schema),
            position=seq,
            detail=f"Cấu trúc {code:02} • {len(schema)} cột",
        )


def volume(path, config):
    period = path.stem[-7:]
    raw = pq.ParquetFile(path)
    n = raw.metadata.num_rows
    simulated = period >= config.start.strftime("%Y-%m")
    stage = "Giả lập" if simulated else "Lịch sử"
    yield record(period, "volume", "Chuyến", n, stage=stage)
    yield record(period, "size", "MB", path.stat().st_size / 1e6, stage=stage)
    # Null vật lý của file gốc, chưa điền phí theo DC2.
    for i, name in enumerate(raw.schema_arrow.names):
        stats = [raw.metadata.row_group(j).column(i).statistics for j in range(raw.num_row_groups)]
        if all(s and s.has_null_count for s in stats):
            missing = sum(s.null_count for s in stats)
        else:
            missing = raw.read(columns=[name])[0].null_count
        if n:
            yield record(period, "null", canonical_name(name) or name, missing / n)
    if simulated:
        counts = Counter()
        for item in raw.read(columns=["VendorID"])[0].combine_chunks().value_counts().to_pylist():
            vendor = item["values"]
            source = config.vendor_source(vendor)
            fmt = {"curb": "JSON", "cmt": "CSV.gz", "mh": "XML" if vendor == 6 else "JSON Lines"}[
                source
            ]
            counts[source, fmt] += item["counts"]
        for (source, fmt), value in counts.items():
            yield record(period, "mix", f"{source.upper()} · {fmt}", value, source=source)
        days = calendar.monthrange(*map(int, period.split("-")))[1]
        # Chỉ Curb và MH đếm bản ghi, CMT đếm file, Portal đếm trang.
        trips = sum(v for (source, _), v in counts.items() if source in ("curb", "mh"))
        yield record(
            period, "target", f"{config.speedup:g}×", trips * config.speedup / (days * 86400)
        )


def quality(report):
    for row in report["vendors"]:
        period = row["period"]
        vendor = str(row["vendor_id"])
        for key, label in (
            ("negative_fare", "Fare âm"),
            ("reversed_time", "Trả trước đón"),
            ("missing_passengers", "Thiếu số khách"),
            ("outside_month", "Lệch tháng"),
        ):
            yield record(period, "vendor", label, row[key], vendor=vendor, detail=str(row["rows"]))


def histogram(folder):
    for row in pq.read_table(folder).to_pylist():
        if row["measure"] not in MEASURES:
            continue
        bucket = row["log2_bucket"]
        if bucket.startswith("+"):
            k = int(bucket[1:])
            label = f"{2**k:g}–{2 ** (k + 1):g}"
        else:
            label = {"missing": "Thiếu", "zero": "0"}.get(bucket, "Âm")
            k = {"Thiếu": -102, "Âm": -101, "0": -100}[label]
        yield record(
            row["month"], "hist", label, row["count"], position=k, detail=MEASURES[row["measure"]]
        )


def documents(args):
    config = load_config()
    report = json.loads(args.quality.read_text(encoding="utf-8-sig"))
    paths = sorted(args.data.rglob("yellow_tripdata_????-??.parquet"))
    paths = [p for p in paths if report["start"] <= p.stem[-7:] <= report["end"]]
    totals = Counter()
    for v in report["vendors"]:
        totals[v["period"]] += v["rows"]
    if not paths or len(paths) != len(totals):
        raise ValueError("Thiếu file tháng hoặc có nhiều file cùng tháng")
    for path in paths:
        if pq.ParquetFile(path).metadata.num_rows != totals.pop(path.stem[-7:], None):
            raise ValueError(f"Số dòng không khớp E6: {path}")
        yield from volume(path, config)
    yield from schema_timeline(args.schemas)
    yield from quality(report)
    for doc in histogram(args.eda / "distributions"):
        if report["start"] <= doc["month"][:7] <= report["end"]:
            yield doc


def main():
    root = PROJECT_ROOT / "dataset"
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=DATASET_DIR)
    parser.add_argument("--schemas", type=Path, default=root / "sample/schema_variants")
    parser.add_argument("--eda", type=Path, default=root / "TV1-E2")
    parser.add_argument("--quality", type=Path, default=root / "TV1-E6.json")
    parser.add_argument("--publish", action="store_true")
    args = parser.parse_args()
    docs = list(documents(args))
    print(Counter(d["kind"] for d in docs))
    if args.publish:
        client = es.client()
        client.indices.create(index=INDEX, mappings=MAPPING, settings={"number_of_replicas": 0})
        helpers.bulk(client, ({"_index": INDEX, "_source": doc} for doc in docs), refresh=True)


if __name__ == "__main__":
    main()
