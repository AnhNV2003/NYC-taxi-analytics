"""E2: phân phối đơn biến, cụm lỗi và bảng ngưỡng đề xuất cho DC4."""

from __future__ import annotations

import numpy as np
import pandas as pd

QUANTILES = (0.001, 0.01, 0.25, 0.5, 0.75, 0.99, 0.999, 0.9999)
# Ngưỡng nghiệp vụ đang dùng trong conf/cleaning_rules.yaml: giá trị hợp lệ nằm trong (lower, upper]
RULES = {
    "trip_distance": (0.0, 100.0, "bad_distance"),
    "trip_duration_min": (1.0, 240.0, "bad_duration"),
    "avg_speed_mph": (None, 80.0, "implausible_speed"),
    "fare_amount": (0.0, 1000.0, "bad_amount"),
    "tip_amount": (None, 500.0, "bad_amount"),
    "tolls_amount": (None, 200.0, "bad_amount"),
    "total_amount": (0.0, None, "bad_amount"),
    "passenger_count": (0.0, 6.0, "bad_passenger_count"),
}
# Điều kiện đếm chính xác (dq_hits) ứng với phần dưới / trên ngưỡng nghiệp vụ
EXACT = {
    "trip_distance": (["distance_zero"], ["distance_gt_100"]),
    "trip_duration_min": (["duration_negative", "duration_0_1"], ["duration_gt_240"]),
    "avg_speed_mph": ([], ["speed_gt_80"]),
    "fare_amount": (["fare_negative", "fare_zero"], ["fare_gt_1000"]),
    "tip_amount": (["tip_negative"], ["tip_gt_500"]),
    "tolls_amount": ([], ["tolls_gt_200"]),
    "total_amount": (["total_nonpositive"], []),
    "passenger_count": (["passengers_zero"], ["passengers_gt_6"]),
}


def histogram(dist: pd.DataFrame) -> pd.DataFrame:
    """Gộp histogram log của các tháng: số dòng, min/max thật trong từng bin."""
    keys = ["measure", "sign", "bin"]
    out = dist.groupby(keys, dropna=False).agg(
        n_all=("n_all", "sum"),
        n_valid=("n_valid", "sum"),
        min=("min", "min"),
        max=("max", "max"),
        lower=("lower", "first"),
        upper=("upper", "first"),
    )
    return out.reset_index().sort_values(["measure", "lower"], na_position="first")


def log_fence(values: np.ndarray, k: float = 1.5) -> tuple[float, float]:
    """Hàng rào Tukey trên thang log10 của giá trị dương (hợp với phân phối lệch phải)."""
    logs = np.log10(values[values > 0])
    if logs.size == 0:
        return np.nan, np.nan
    q1, q3 = np.quantile(logs, [0.25, 0.75])
    return 10 ** (q1 - k * (q3 - q1)), 10 ** (q3 + k * (q3 - q1))


def thresholds(sample: pd.DataFrame, hist: pd.DataFrame, hits: pd.DataFrame) -> pd.DataFrame:
    """So ngưỡng theo percentile, IQR, IQR thang log và ngưỡng nghiệp vụ cho từng biến."""
    checks = hits.loc[hits.kind == "check"].groupby("name")["count"].sum()
    rows = []
    for measure, (lower, upper, rule) in RULES.items():
        values = sample[measure].dropna().to_numpy(dtype="float64")
        qs = np.quantile(values, QUANTILES)
        q1, q3 = qs[2], qs[4]
        lo_log, hi_log = log_fence(values)
        part = hist.loc[(hist.measure == measure) & hist["sign"].notna()]
        below, above = EXACT[measure]
        n = part.n_all.sum()
        rows.append(
            {
                "measure": measure,
                "rows": int(n),
                "min": part["min"].min(),
                "max": part["max"].max(),
                **{
                    f"p{q * 100:g}".replace(".", "_"): v for q, v in zip(QUANTILES, qs, strict=True)
                },
                "iqr_lower": q1 - 1.5 * (q3 - q1),
                "iqr_upper": q3 + 1.5 * (q3 - q1),
                "log_iqr_lower": lo_log,
                "log_iqr_upper": hi_log,
                "rule": rule,
                "rule_lower": lower,
                "rule_upper": upper,
                "share_below_rule": sum(checks.get(c, 0) for c in below) / n,
                "share_above_rule": sum(checks.get(c, 0) for c in above) / n,
                "share_above_iqr": float(np.mean(values > q3 + 1.5 * (q3 - q1))),
                "share_above_log_iqr": float(np.mean(values > hi_log)),
            }
        )
    return pd.DataFrame(rows)


def error_clusters(hits: pd.DataFrame) -> pd.DataFrame:
    """Số dòng của từng cụm lỗi và từng cờ rulebook theo năm × hãng."""
    hits = hits.assign(year=hits.period.str[:4].astype(int))
    rows = (
        hits.loc[(hits.kind == "check") & (hits.name == "rows")]
        .groupby(["year", "vendor_id"])["count"]
        .sum()
        .rename("rows")
    )
    out = hits.loc[hits.name != "rows"].groupby(["year", "vendor_id", "kind", "name"])["count"]
    out = out.sum().reset_index().join(rows, on=["year", "vendor_id"])
    return out.assign(share=out["count"] / out["rows"])


def drift(dist: pd.DataFrame, split: str = "2023-09") -> pd.DataFrame:
    """E6: PSI và KS (xấp xỉ theo bin) giữa 80% lịch sử (< split) và 20% giả lập (>= split)."""
    part = dist.loc[dist["sign"].notna()].assign(test=dist.period >= split)
    rows = []
    for measure, m in part.groupby("measure"):
        wide = m.pivot_table(index="lower", columns="test", values="n_all", aggfunc="sum")
        wide = wide.reindex(columns=[False, True]).fillna(0).sort_index()
        p, q = (wide[c] / wide[c].sum() for c in (False, True))
        # Bin rỗng ở một phía: thay bằng 1e-6 để PSI hữu hạn
        pe, qe = p.clip(lower=1e-6), q.clip(lower=1e-6)
        rows.append(
            {
                "measure": measure,
                "rows_train": int(wide[False].sum()),
                "rows_test": int(wide[True].sum()),
                "psi": float(((qe - pe) * np.log(qe / pe)).sum()),
                "ks": float((p.cumsum() - q.cumsum()).abs().max()),
            }
        )
    return pd.DataFrame(rows)
