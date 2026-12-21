"""G0: materialize dữ liệu giả lập một lần thành kho riêng cho từng nguồn + ground truth.

Đầu ra (SIM_STORE_DIR, mặc định dataset/sim_store/):
  <source>/date=YYYY-MM-DD/<YYYY-MM>.parquet  bản ghi công bố, sắp theo (available_at, rec_key)
  truth/<YYYY-MM>.parquet                     phiên bản cuối của mỗi chuyến (đáp án cho C5)
  manifest.json                               số liệu tổng, cấu hình đã dùng

`--extend`: nối thêm từ mốc `end` trong manifest tới SIM_END, giữ nguyên dữ liệu đã có.
`--upload`: chỉ chép truth/ và portal/ lên Silo `sim_store/` (batch C5, DC6 đọc từ đó).

Tất định: RNG seed = (seed, tháng); build lại 2 lần ra cùng nội dung.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import sys
from dataclasses import replace
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from simulator.config import SOURCES, SimConfig, load_config
from taxi.columns import canonical_name

TRIP_FIELDS = [
    "vendor_id",
    "pickup_datetime",
    "dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "ratecode_id",
    "store_and_fwd_flag",
    "pu_location_id",
    "do_location_id",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "airport_fee",
    "cbd_congestion_fee",
    "request_source",
]
RECORD_COLUMNS = [
    "trip_uid",
    "version",
    "status",
    "updated_at",
    "available_at",
    "rec_key",
    "dup",
    "corrupt",
    "source",
    *TRIP_FIELDS,
]


def periods_in(cfg: SimConfig) -> list[str]:
    out, cur = [], datetime(cfg.start.year, cfg.start.month, 1)
    while cur < cfg.end:
        out.append(cur.strftime("%Y-%m"))
        cur = datetime(cur.year + (cur.month == 12), cur.month % 12 + 1, 1)
    return out


def _seconds(rng: np.random.Generator, lo: float, hi: float, n: int) -> pd.TimedeltaIndex:
    return pd.to_timedelta(rng.uniform(lo, hi, n).round(0), unit="s")


def _publish_time(cfg: SimConfig, source: pd.Series, base: pd.Series, rng) -> pd.Series:
    """Thời điểm nguồn công bố một bản ghi có mốc `base` (trả khách hoặc cập nhật)."""
    out = base.copy()
    for name in ("curb", "mh"):
        mask = (source == name).to_numpy()
        lo, hi = cfg["delay_seconds"][name]
        out[mask] = base[mask] + _seconds(rng, lo, hi, int(mask.sum()))
    mask = (source == "cmt").to_numpy()
    # CMT: gom theo file 15 phút, công bố lúc hết cửa sổ
    out[mask] = base[mask].dt.floor(f"{cfg['cmt_file_minutes']}min") + pd.Timedelta(
        minutes=cfg["cmt_file_minutes"]
    )
    return out


def load_period(cfg: SimConfig, period: str) -> tuple[pd.DataFrame, tuple[datetime, datetime]]:
    year, month = period.split("-")
    path = cfg.dataset_dir / year / month / f"yellow_tripdata_{period}.parquet"
    table = pq.read_table(path)
    table = table.rename_columns([canonical_name(c) or c for c in table.column_names])
    start = datetime(int(year), int(month), 1)
    end = datetime(start.year + (start.month == 12), start.month % 12 + 1, 1)
    # lọc trên Arrow rồi mới sang pandas: tháng dở không phải nạp cả tháng vào RAM
    keep = np.ones(table.num_rows, dtype=bool)
    pickup = table["pickup_datetime"].to_numpy()
    if cfg.end < end:
        keep &= pickup < np.datetime64(cfg.end)
    if cfg.start > start:
        keep &= pickup >= np.datetime64(cfg.start)
    rows = np.flatnonzero(keep)
    df = table.filter(pa.array(keep)).to_pandas()
    del table
    if "_tlc_source_row" in df:
        rows = df.pop("_tlc_source_row").to_numpy()
    for col in TRIP_FIELDS:
        if col not in df:
            df[col] = None
    # trip_uid theo vị trí dòng trong file gốc, không đổi khi lọc
    df["trip_uid"] = period.replace("-", "") + "-" + pd.Series(rows).astype(str).str.zfill(9)
    return df, (max(start, cfg.start), min(end, cfg.end))


def build_period(cfg: SimConfig, period: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Trả về (records, truth) cho một tháng."""
    df, (lo, hi) = load_period(cfg, period)
    rng = np.random.default_rng([cfg.seed, int(period.replace("-", ""))])
    n = len(df)
    vendors = {v: cfg.vendor_source(int(v)) for v in df["vendor_id"].dropna().unique()}
    df["source"] = df["vendor_id"].map(vendors).fillna(cfg["sources"]["default"])
    # mốc gốc: trả khách, kẹp vào cửa sổ tháng (timestamp rác như năm 2001/2098)
    base = df["dropoff_datetime"].clip(lo, hi - timedelta(seconds=1))
    df["version"], df["status"], df["updated_at"] = 1, "completed", base
    df["available_at"] = _publish_time(cfg, df["source"], base, rng)
    late = (rng.random(n) < cfg["late_rate"]) & (df["source"] != "cmt").to_numpy()
    lh = cfg["late_hours"]
    df.loc[late, "available_at"] += _seconds(rng, lh[0] * 3600, lh[1] * 3600, int(late.sum()))
    df["dup"] = False

    parts = [df]
    rh = cfg["revision_hours"]
    # Bản sửa (version 2, 3): tip hoặc fare thay đổi, công bố sau 1-48 giờ ảo
    rev = df[rng.random(n) < cfg["revision_rate"]].copy()
    current = rev
    for version, share in ((2, 1.0), (3, cfg["second_revision_share"])):
        current = current[rng.random(len(current)) < share].copy()
        if current.empty:
            break
        m = len(current)
        delta = np.where(
            current["payment_type"] == 1,
            rng.uniform(0.5, 5.0, m).round(2),
            rng.choice([-2.5, -1.0, 1.0, 2.5], m),
        )
        tip = (current["payment_type"] == 1).to_numpy()
        current.loc[tip, "tip_amount"] = (current.loc[tip, "tip_amount"] + delta[tip]).round(2)
        current.loc[~tip, "fare_amount"] = (current.loc[~tip, "fare_amount"] + delta[~tip]).round(2)
        current["total_amount"] = (current["total_amount"] + delta).round(2)
        current["version"] = version
        current["updated_at"] = current["updated_at"] + _seconds(rng, rh[0] * 3600, rh[1] * 3600, m)
        current["available_at"] = _publish_time(cfg, current["source"], current["updated_at"], rng)
        parts.append(current)
    # Huỷ sau khi công bố: version kế tiếp, status = voided
    pre = pd.concat(parts, ignore_index=True)
    last = pre.sort_values("version").groupby("trip_uid", sort=False).tail(1)
    void = last[rng.random(len(last)) < cfg["void_rate"]].copy()
    void["version"] += 1
    void["status"] = "voided"
    void["updated_at"] = void["updated_at"] + _seconds(rng, rh[0] * 3600, rh[1] * 3600, len(void))
    void["available_at"] = _publish_time(cfg, void["source"], void["updated_at"], rng)
    parts.append(void)
    records = pd.concat(parts, ignore_index=True)

    # Bản lặp (~1%): cùng nội dung, công bố lại muộn hơn một chút
    dup = records[rng.random(len(records)) < cfg["duplicate_rate"]].copy()
    offset = np.where(dup["source"] == "cmt", 900.0, rng.uniform(1, 600, len(dup)))
    dup["available_at"] = dup["available_at"] + pd.to_timedelta(offset.round(0), unit="s")
    dup["dup"] = True
    records = pd.concat([records, dup], ignore_index=True)
    records["corrupt"] = rng.random(len(records)) < cfg["corrupt_rate"]
    records["rec_key"] = (
        records["trip_uid"]
        + "."
        + records["version"].astype(str)
        + np.where(records["dup"], ".d", "")
    )
    # Chỉ giữ bản ghi công bố trước khi đồng hồ dừng (SIM_END + drain)
    records = records[records["available_at"] < cfg.publish_end]
    records = records.sort_values(["available_at", "rec_key"]).reset_index(drop=True)

    final = records[~records["dup"]].sort_values("version").groupby("trip_uid").tail(1)
    first = records.groupby("trip_uid")["available_at"].min().rename("first_available_at")
    corrupt = records.groupby("trip_uid")["corrupt"].any().rename("any_corrupt")
    truth = (
        final.rename(
            columns={
                "version": "final_version",
                "status": "final_status",
                "available_at": "final_available_at",
            }
        )
        .merge(first, on="trip_uid")
        .merge(corrupt, on="trip_uid")[
            [
                "trip_uid",
                "source",
                "final_version",
                "final_status",
                "first_available_at",
                "final_available_at",
                "any_corrupt",
                "pickup_datetime",
                "dropoff_datetime",
                "pu_location_id",
                "do_location_id",
                "fare_amount",
                "tip_amount",
                "total_amount",
            ]
        ]
        .sort_values("trip_uid")
        .reset_index(drop=True)
    )
    return records[RECORD_COLUMNS], truth


def portal_hourly(truth: pd.DataFrame) -> pd.DataFrame:
    """G4: tổng hợp zone x giờ đón của chuyến không bị huỷ (cũng là đáp án cho C4)."""
    done = truth[truth["final_status"] != "voided"]
    return (
        done.groupby([done["pickup_datetime"].dt.floor("h").rename("hour"), "pu_location_id"])
        .agg(
            trips=("trip_uid", "size"),
            revenue=("total_amount", "sum"),
            avg_fare=("fare_amount", "mean"),
            avg_tip=("tip_amount", "mean"),
        )
        .reset_index()
        .rename(columns={"pu_location_id": "zone"})
    )


def _write(df: pd.DataFrame, path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(table, path, compression="zstd")


def build(cfg: SimConfig, extend: bool = False) -> dict:
    stats: dict = {"periods": {}, "records": {s: 0 for s in SOURCES}, "trips": 0}
    first, suffix = cfg.start, ""
    if extend:
        stats = json.loads((cfg.store_dir / "manifest.json").read_text(encoding="utf-8"))
        cfg = replace(cfg, start=datetime.fromisoformat(stats["end"]))
        if cfg.end <= cfg.start:
            raise ValueError(f"SIM_END phải sau mốc đã có {cfg.start}")
        suffix = f"-from{cfg.start:%Y%m%d}"
    elif cfg.store_dir.exists():
        shutil.rmtree(cfg.store_dir)
    for period in periods_in(cfg):
        records, truth = build_period(cfg, period)
        for (source, day), part in records.groupby(
            [records["source"], records["available_at"].dt.strftime("%Y-%m-%d")]
        ):
            _write(part, cfg.store_dir / source / f"date={day}" / f"{period}{suffix}.parquet")
            stats["records"][source] += len(part)
        _write(truth, cfg.store_dir / "truth" / f"{period}{suffix}.parquet")
        _write(portal_hourly(truth), cfg.store_dir / "portal" / f"{period}{suffix}.parquet")
        stats["periods"][period + suffix] = {
            "trips": len(truth),
            "by_source": truth["source"].value_counts().to_dict(),
            "voided": int((truth["final_status"] == "voided").sum()),
            "revised": int((truth["final_version"] > 1).sum()),
        }
        stats["trips"] += len(truth)
        print(f"{period}: {len(truth)} trips, {len(records)} records", flush=True)
    raw = json.dumps(cfg.raw, sort_keys=True, default=str)
    stats.update(
        start=first.isoformat(),
        end=cfg.end.isoformat(),
        seed=cfg.seed,
        config_sha1=hashlib.sha1(raw.encode()).hexdigest(),
    )
    (cfg.store_dir / "manifest.json").write_text(json.dumps(stats, indent=2), encoding="utf-8")
    return stats


def upload(cfg: SimConfig, store=None) -> int:
    """Chép truth/ và portal/ lên Silo; file cùng kích thước đã có thì bỏ qua."""
    from taxi.storage import key, object_store

    store = store or object_store()
    copied = 0
    for name in ("truth", "portal"):
        for path in sorted((cfg.store_dir / name).glob("*.parquet")):
            target = key("sim_store", name, path.name)
            if store.get_file_info(target).size == path.stat().st_size:
                continue
            with path.open("rb") as src, store.open_output_stream(target) as dst:
                shutil.copyfileobj(src, dst)
            copied += 1
    return copied


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--extend", action="store_true", help="nối thêm tới SIM_END, không xoá")
    parser.add_argument("--upload", action="store_true", help="chỉ chép truth/portal lên Silo")
    args = parser.parse_args()
    if args.upload:
        print(json.dumps({"uploaded": upload(load_config())}))
        return 0
    stats = build(load_config(), args.extend)
    print(json.dumps({k: stats[k] for k in ("trips", "records", "start", "end")}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
