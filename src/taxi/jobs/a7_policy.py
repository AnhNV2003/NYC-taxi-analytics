"""A7: tác động chính sách giá bằng difference-in-differences (DiD) trên silver.

Mỗi chính sách: chia tuần (7 ngày tính từ ngày hiệu lực) trong ±26 tuần, so nhóm xử lý với nhóm đối
chứng theo số chuyến (log), giá TB và tốc độ TB. Ước lượng OLS
`y = a + b*treat + c*post + d*treat*post`, sai số chuẩn HC1; kiểm tra xu hướng song song bằng độ dốc
chênh lệch hai nhóm trong giai đoạn trước. Thiếu dữ liệu một phía thì ghi `insufficient_data`.

Chạy: `python -m taxi.jobs.a7_policy [--policy congestion_2019] [--publish]`.
"""

from __future__ import annotations

import argparse
import math
from dataclasses import dataclass
from datetime import date, timedelta

import numpy as np
import pandas as pd
import pyarrow.dataset as ds

from taxi.es import zones
from taxi.jobs.analytics_io import dataset, publish, save
from taxi.storage import SILVER_TRIPS

WEEKS = 26
UNKNOWN = {264, 265}
# Vùng thu phí CBD (Manhattan dưới đường 60): zone có > 90% chuyến đón và trả bị thu
# `cbd_congestion_fee` trong dữ liệu 2025-03 (TLC); các zone vắt ngang đường 60 không tính.
CBD_ZONES = frozenset(
    {4, 12, 13, 45, 48, 50, 68, 79, 87, 88, 90, 100, 107, 113, 114, 125, 137, 144, 148}
    | {158, 161, 162, 163, 164, 170, 186, 209, 211, 224, 229, 230, 231, 232, 233, 234}
    | {246, 249, 261}
)
COLUMNS = [
    "pickup_date",
    "pu_location_id",
    "do_location_id",
    "is_valid_demand",
    "is_valid_fare",
    "is_valid_duration",
    "fare_amount",
    "trip_distance",
    "trip_duration_min",
]


@dataclass(frozen=True)
class Policy:
    name: str
    effective: date
    treated: str  # mô tả nhóm xử lý
    control: str


POLICIES = {
    "congestion_2019": Policy(
        "congestion_2019",
        date(2019, 2, 1),
        "chuyến đón và trả trong Manhattan",
        "chuyến đón và trả ngoài Manhattan",
    ),
    "cbd_2025": Policy(
        "cbd_2025",
        date(2025, 1, 5),
        "chuyến đón hoặc trả trong vùng CBD",
        "chuyến không đón/trả trong CBD",
    ),
}


def assign_group(frame: pd.DataFrame, policy: Policy, manhattan: set[int]) -> pd.Series:
    """'treated' / 'control' / None (bỏ: zone không rõ hoặc không thuộc nhóm nào)."""
    pu, do = frame.pu_location_id, frame.do_location_id
    known = ~pu.isin(UNKNOWN) & ~do.isin(UNKNOWN) & pu.notna() & do.notna()
    if policy.name == "congestion_2019":
        pu_m, do_m = pu.isin(manhattan), do.isin(manhattan)
        treated, control = pu_m & do_m, ~pu_m & ~do_m
    else:
        pu_c, do_c = pu.isin(CBD_ZONES), do.isin(CBD_ZONES)
        treated, control = pu_c | do_c, ~pu_c & ~do_c
    group = pd.Series(None, index=frame.index, dtype="object")
    group[known & treated] = "treated"
    group[known & control] = "control"
    return group


def weekly_sums(frame: pd.DataFrame, policy: Policy, manhattan: set[int]) -> pd.DataFrame:
    """Tổng theo (nhóm, tuần tương đối so với ngày hiệu lực) cho một lô chuyến."""
    group = assign_group(frame, policy, manhattan)
    days = (pd.to_datetime(frame.pickup_date) - pd.Timestamp(policy.effective)).dt.days
    fare, duration = frame.is_valid_fare, frame.is_valid_duration
    parts = pd.DataFrame(
        {
            "group": group,
            "week": days // 7,
            "trips": frame.is_valid_demand.astype(int),
            "n_fare": fare.astype(int),
            "fare": frame.fare_amount.where(fare, 0.0),
            "miles": frame.trip_distance.where(duration, 0.0),
            "minutes": frame.trip_duration_min.where(duration, 0.0),
        }
    ).dropna(subset=["group"])
    return parts.groupby(["group", "week"]).sum()


def weekly_metrics(sums: pd.DataFrame) -> pd.DataFrame:
    out = sums.reset_index()
    out["avg_fare"] = out.fare / out.n_fare.replace(0, np.nan)
    out["avg_speed_mph"] = 60 * out.miles / out.minutes.replace(0, np.nan)
    out["log_trips"] = np.log(out.trips.replace(0, np.nan))
    out["post"] = (out.week >= 0).astype(int)
    return out[["group", "week", "post", "trips", "log_trips", "avg_fare", "avg_speed_mph"]]


def _p_value(z: float) -> float:
    return math.erfc(abs(z) / math.sqrt(2))


def did(weekly: pd.DataFrame, metric: str) -> dict:
    """OLS y = a + b*treat + c*post + d*treat*post, SE HC1, và kiểm tra xu hướng song song."""
    rows = weekly.dropna(subset=[metric])
    treat = (rows.group == "treated").to_numpy(float)
    post = rows.post.to_numpy(float)
    x = np.column_stack([np.ones(len(rows)), treat, post, treat * post])
    y = rows[metric].to_numpy(float)
    beta, *_ = np.linalg.lstsq(x, y, rcond=None)
    resid = y - x @ beta
    n, k = x.shape
    bread = np.linalg.inv(x.T @ x)
    meat = x.T @ (x * resid[:, None] ** 2)
    se = math.sqrt((bread @ meat @ bread)[3, 3] * n / (n - k))
    effect = float(beta[3])
    pre = rows[rows.post == 0].pivot(index="week", columns="group", values=metric).dropna()
    gap = pre.treated - pre.control
    slope, slope_p = float("nan"), float("nan")
    if len(gap) >= 3:
        t = gap.index.to_numpy(float)
        xt = np.column_stack([np.ones(len(t)), t])
        b, *_ = np.linalg.lstsq(xt, gap.to_numpy(float), rcond=None)
        r = gap.to_numpy(float) - xt @ b
        s2 = (r @ r) / (len(t) - 2)
        slope_se = math.sqrt(s2 * np.linalg.inv(xt.T @ xt)[1, 1])
        slope = float(b[1])
        # chênh lệch không đổi tuyệt đối (se = 0): xu hướng song song hoàn toàn
        slope_p = _p_value(slope / slope_se) if slope_se > 0 else float(abs(slope) < 1e-12)
    treated_pre = rows[(rows.group == "treated") & (rows.post == 0)][metric].mean()
    pct = math.expm1(effect) if metric == "log_trips" else effect / treated_pre
    return {
        "metric": "trips" if metric == "log_trips" else metric,
        "did": round(effect, 6),
        "se": round(se, 6),
        "ci_low": round(effect - 1.96 * se, 6),
        "ci_high": round(effect + 1.96 * se, 6),
        "p_value": round(_p_value(effect / se), 6) if se > 0 else 0.0,
        "effect_pct": round(100 * float(pct), 3),
        "pretrend_slope": round(slope, 6),
        "pretrend_p": round(slope_p, 6),
        "parallel_trends": bool(slope_p >= 0.05) if not math.isnan(slope_p) else None,
    }


def analyse(policy: Policy, weekly: pd.DataFrame) -> list[dict]:
    """Kết quả DiD theo chỉ số; thiếu tuần trước/sau của một nhóm thì báo insufficient_data."""
    covered = weekly.groupby(["group", "post"]).week.nunique()
    need = [(g, p) for g in ("treated", "control") for p in (0, 1)]
    weeks = {f"{g}_{'post' if p else 'pre'}_weeks": int(covered.get((g, p), 0)) for g, p in need}
    base = {"policy": policy.name, "effective": policy.effective.isoformat(), **weeks}
    base |= {"treated": policy.treated, "control": policy.control}
    if min(weeks.values()) < 4:
        return [{**base, "status": "insufficient_data"}]
    metrics = ("log_trips", "avg_fare", "avg_speed_mph")
    return [{**base, "status": "ok", **did(weekly, m)} for m in metrics]


def run_policy(policy: Policy, manhattan: set[int]) -> tuple[pd.DataFrame, list[dict]]:
    start = policy.effective - timedelta(weeks=WEEKS)
    end = policy.effective + timedelta(weeks=WEEKS)
    day = ds.field("pickup_date")
    batches = dataset(SILVER_TRIPS).to_batches(
        columns=COLUMNS,
        filter=(day >= start) & (day < end),
        batch_size=262144,
        batch_readahead=1,
        fragment_readahead=1,
    )
    total = None
    for batch in batches:
        if batch.num_rows:
            part = weekly_sums(batch.to_pandas(), policy, manhattan)
            total = part if total is None else total.add(part, fill_value=0)
    if total is None:
        weekly = pd.DataFrame(columns=["group", "week", "post"])
    else:
        weekly = weekly_metrics(total)
    return weekly.assign(policy=policy.name), analyse(policy, weekly)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--policy", choices=sorted(POLICIES), action="append")
    parser.add_argument("--publish", action="store_true")
    args = parser.parse_args()
    manhattan = {z for z, (borough, _) in zones().items() if borough == "Manhattan"}
    weekly, results = [], []
    for name in args.policy or sorted(POLICIES):
        frame, rows = run_policy(POLICIES[name], manhattan)
        weekly.append(frame)
        results += rows
        for row in rows:
            print({k: row.get(k) for k in ("policy", "status", "metric", "effect_pct", "p_value")})
    views = {
        "a7_policy_weekly": pd.concat(weekly, ignore_index=True),
        "a7_policy_did": pd.DataFrame(results),
    }
    for name, frame in views.items():
        save(name, frame)
    if args.publish:
        publish("analytics-policy", {"a7_policy_did": views["a7_policy_did"]})


if __name__ == "__main__":
    main()
