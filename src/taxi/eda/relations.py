"""E3: tương quan, mô hình giá kỳ vọng, kiểm tra tổng tiền và yếu tố quyết định tip."""

from __future__ import annotations

import numpy as np
import pandas as pd

CORR_VARS = [
    "trip_distance",
    "trip_duration_min",
    "avg_speed_mph",
    "fare_amount",
    "tip_amount",
    "tolls_amount",
    "total_amount",
    "passenger_count",
    "pickup_hour",
]
SUMS = ["n", "s_x1", "s_x2", "s_y", "s_x1x1", "s_x2x2", "s_x1x2", "s_x1y", "s_x2y", "s_yy"]
MIN_ROWS = 1000


def correlations(sample: pd.DataFrame) -> pd.DataFrame:
    """Pearson và Spearman trên mẫu chuyến có fare và thời lượng hợp lệ (tất cả / thẻ)."""
    base = sample.loc[sample.is_valid_fare & sample.is_valid_duration]
    frames = []
    for population, part in {"valid": base, "card": base.loc[base.payment_type == 1]}.items():
        data = part[CORR_VARS].dropna().astype("float64")
        pearson = data.corr().stack().rename("pearson")
        spearman = data.rank().corr().stack().rename("spearman")
        out = pd.concat([pearson, spearman], axis=1).rename_axis(["left", "right"])
        frames.append(out.reset_index().assign(population=population, n=len(data)))
    return pd.concat(frames, ignore_index=True)


def fit_ols(s: pd.Series) -> dict:
    """Giải fare = a + b·dặm + c·phút từ các tổng tích luỹ (phương trình chuẩn)."""
    n = s["n"]
    xtx = np.array(
        [
            [n, s.s_x1, s.s_x2],
            [s.s_x1, s.s_x1x1, s.s_x1x2],
            [s.s_x2, s.s_x1x2, s.s_x2x2],
        ]
    )
    xty = np.array([s.s_y, s.s_x1y, s.s_x2y])
    beta = np.linalg.solve(xtx, xty)
    sse = s.s_yy - 2 * beta @ xty + beta @ xtx @ beta
    sst = s.s_yy - s.s_y**2 / n

    def corr(sxy, sx, sxx, sy, syy):
        return (n * sxy - sx * sy) / np.sqrt((n * sxx - sx**2) * (n * syy - sy**2))

    return {
        "intercept": beta[0],
        "per_mile": beta[1],
        "per_minute": beta[2],
        "r2": 1 - sse / sst,
        "r2_distance_only": corr(s.s_x1y, s.s_x1, s.s_x1x1, s.s_y, s.s_yy) ** 2,
        "corr_fare_duration": corr(s.s_x2y, s.s_x2, s.s_x2x2, s.s_y, s.s_yy),
        "sigma": np.sqrt(max(sse, 0) / (n - 3)),
        "mean_fare": s.s_y / n,
    }


def fare_models(ols: pd.DataFrame) -> pd.DataFrame:
    """Mô hình giá theo giai đoạn cước × RatecodeID, theo năm (code 1) và theo hãng (code 1)."""
    ols = ols.assign(year=ols.period.str[:4].astype(int))
    groups = {
        "period": ["fare_period", "ratecode_id"],
        "year": ["year", "fare_period", "ratecode_id"],
        "vendor": ["fare_period", "ratecode_id", "vendor_id"],
    }
    rows = []
    for scope, keys in groups.items():
        part = ols if scope == "period" else ols.loc[ols.ratecode_id == 1]
        for values, s in part.groupby(keys)[SUMS].sum().iterrows():
            if s["n"] < MIN_ROWS:
                continue
            rows.append({"scope": scope, **dict(zip(keys, values, strict=True)), **fit_ols(s)})
    out = pd.DataFrame(rows)
    return out.astype({"n": "int64"}) if "n" in out else out


def residual_outliers(sample: pd.DataFrame, model: pd.Series) -> pd.DataFrame:
    """Tỷ lệ chuyến code 1 sau 12/2022 lệch giá kỳ vọng quá 3σ/5σ, theo hãng."""
    part = sample.loc[
        sample.is_valid_fare
        & sample.is_valid_duration
        & (sample.ratecode_id == 1)
        & (sample.pickup_datetime >= pd.Timestamp("2022-12-19", tz="America/New_York"))
    ]
    expected = (
        model.intercept
        + model.per_mile * part.trip_distance
        + model.per_minute * part.trip_duration_min
    )
    resid = part.fare_amount - expected
    mad = 1.4826 * np.median(np.abs(resid - np.median(resid)))
    frame = part.assign(
        above3=resid > 3 * model.sigma, above5=resid.abs() > 5 * model.sigma, resid=resid
    )
    out = frame.groupby("vendor_id").agg(
        n=("resid", "size"),
        share_above_3sigma=("above3", "mean"),
        share_abs_5sigma=("above5", "mean"),
    )
    return out.reset_index().assign(sigma_ols=model.sigma, sigma_robust=mad)


def total_consistency(check: pd.DataFrame) -> pd.DataFrame:
    """Tỷ lệ total khớp tổng thành phần (±$0.05) theo năm × hãng × cách thanh toán."""
    check = check.assign(year=check.period.str[:4].astype(int))
    cols = ["n", "n_exact", "n_flagged", "n_total_above", "n_total_below", "s_diff", "s_abs_diff"]
    out = check.groupby(["year", "vendor_id", "payment_type"])[cols].sum().reset_index()
    return out.assign(
        exact_share=out.n_exact / out.n,
        flagged_share=out.n_flagged / out.n,
        mean_abs_diff=out.s_abs_diff / out.n,
    )


def tip_drivers(tips: pd.DataFrame, sample: pd.DataFrame) -> pd.DataFrame:
    """Tip theo cách thanh toán, loại chuyến (toàn bộ dòng) và theo giờ, quãng đường (mẫu, thẻ)."""
    tips = tips.assign(year=tips.period.str[:4].astype(int))
    frames = []
    for dim in ["payment_type", "trip_type", "vendor_id"]:
        part = tips if dim == "payment_type" else tips.loc[tips.payment_type == 1]
        g = part.groupby(["year", dim])[["n", "n_zero_tip", "s_tip", "s_fare"]].sum()
        g = g.reset_index().rename(columns={dim: "value"}).assign(dimension=dim)
        frames.append(g)
    card = sample.loc[sample.is_valid_tip & (sample.payment_type == 1) & (sample.fare_amount > 0)]
    card = card.assign(
        year=card.pickup_datetime.dt.year,
        n=1,
        n_zero_tip=(card.tip_amount == 0).astype(int),
        s_tip=card.tip_amount,
        s_fare=card.fare_amount,
        distance_band=pd.cut(
            card.trip_distance,
            [0, 1, 2, 5, 10, 20, np.inf],
            labels=["<1", "1-2", "2-5", "5-10", "10-20", "20+"],
        ).astype(str),
        passengers=card.passenger_count.astype("Int64").astype(str),
    )
    for dim in ["pickup_hour", "distance_band", "passengers"]:
        g = card.groupby(["year", dim])[["n", "n_zero_tip", "s_tip", "s_fare"]].sum()
        g = g.reset_index().rename(columns={dim: "value"}).assign(dimension=f"{dim}_sample")
        frames.append(g)
    out = pd.concat(frames, ignore_index=True).astype({"value": str})
    return out.assign(tip_pct=out.s_tip / out.s_fare, zero_tip_share=out.n_zero_tip / out.n)
