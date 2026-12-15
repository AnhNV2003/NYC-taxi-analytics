"""E5: mức tập trung theo zone, ma trận OD, dòng xe ròng, thay đổi qua các năm, phân cụm zone."""

from __future__ import annotations

import numpy as np
import pandas as pd

NY = "America/New_York"
AIRPORTS = {1: "EWR", 132: "JFK", 138: "LGA"}


def area_of(zone_id: int, lookup: dict) -> str:
    if zone_id in AIRPORTS:
        return "airport"
    if zone_id not in lookup or zone_id in (264, 265):
        return "unknown"
    return "manhattan" if lookup[zone_id][0] == "Manhattan" else "outer_boroughs"


def with_local_time(zone_hour: pd.DataFrame) -> pd.DataFrame:
    local = zone_hour.hour_start.dt.tz_convert(NY)
    return zone_hour.assign(
        date=local.dt.normalize().dt.tz_localize(None),
        year=local.dt.year,
        hour=local.dt.hour,
        day_of_week=local.dt.day_of_week + 1,
    )


def zone_year(zh: pd.DataFrame, od: pd.DataFrame, lookup: dict) -> pd.DataFrame:
    """Chuyến đón/trả, doanh thu, thị phần và thứ hạng theo zone × năm."""
    counts = zh.groupby(["year", "zone_id"])[["pickups", "dropoffs"]].sum()
    od = od.assign(year=od.period.str[:4].astype(int))
    money = od.groupby(["year", "pu_location_id"])[["revenue", "n_fare", "minutes", "n_duration"]]
    money = money.sum().rename_axis(["year", "zone_id"])
    out = counts.join(money, how="left").reset_index()
    out["share"] = out.pickups / out.groupby("year").pickups.transform("sum")
    out["rank"] = out.groupby("year").pickups.rank(method="min", ascending=False).astype(int)
    out["borough"] = out.zone_id.map(lambda z: lookup.get(z, ("Unknown", ""))[0])
    out["zone"] = out.zone_id.map(lambda z: lookup.get(z, ("", "Unknown"))[1])
    out["area"] = out.zone_id.map(lambda z: area_of(z, lookup))
    return out


def area_year(zy: pd.DataFrame) -> pd.DataFrame:
    """Tỷ trọng chuyến và doanh thu theo khu vực (Manhattan, sân bay, ngoại ô) mỗi năm."""
    g = zy.groupby(["year", "area"])[["pickups", "revenue", "n_fare", "minutes", "n_duration"]]
    out = g.sum().reset_index()
    total = out.groupby("year")[["pickups", "revenue"]].transform("sum")
    return out.assign(
        pickup_share=out.pickups / total.pickups,
        revenue_share=out.revenue / total.revenue,
        avg_revenue=out.revenue / out.n_fare,
        avg_minutes=out.minutes / out.n_duration,
    )


def gini(values: np.ndarray) -> float:
    """Hệ số Gini của phân phối chuyến giữa các zone."""
    v = np.sort(np.asarray(values, dtype="float64"))
    n = v.size
    if n == 0 or v.sum() == 0:
        return float("nan")
    return float((2 * np.arange(1, n + 1) - n - 1) @ v / (n * v.sum()))


def concentration(zy: pd.DataFrame, zones: list[int]) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Đường Lorenz và Gini theo năm trên các zone thật (đủ zone, zone không có chuyến = 0)."""
    lorenz, summary = [], []
    for year, part in zy.groupby("year"):
        trips = part.set_index("zone_id").pickups.reindex(zones, fill_value=0).sort_values()
        cum = trips.cumsum() / trips.sum()
        lorenz.append(
            pd.DataFrame(
                {
                    "year": year,
                    "zone_fraction": np.arange(1, len(trips) + 1) / len(trips),
                    "lorenz_share": cum.to_numpy(),
                }
            )
        )
        top = trips.sort_values(ascending=False)
        summary.append(
            {
                "year": year,
                "gini": gini(trips.to_numpy()),
                "top10_share": top.iloc[:10].sum() / top.sum(),
                "top20_share": top.iloc[:20].sum() / top.sum(),
                "top50_share": top.iloc[:50].sum() / top.sum(),
                "zones_under_1000": int((trips < 1000).sum()),
            }
        )
    return pd.concat(lorenz, ignore_index=True), pd.DataFrame(summary)


def recovery(zy: pd.DataFrame, base: int = 2019, years=(2021, 2023, 2025)) -> pd.DataFrame:
    """Hồi phục sau COVID: chuyến đón năm sau / năm gốc, theo zone."""
    wide = zy.pivot_table(index="zone_id", columns="year", values="pickups", aggfunc="sum")
    meta = zy.drop_duplicates("zone_id").set_index("zone_id")[["borough", "zone", "area"]]
    out = meta.join(wide.reindex(columns=[base, *years]).fillna(0))
    out.columns = [str(c) for c in out.columns]
    for y in years:
        out[f"ratio_{y}"] = out[str(y)] / out[str(base)].where(out[str(base)] > 0)
    return out.reset_index()


def od_matrix(od: pd.DataFrame) -> pd.DataFrame:
    """Ma trận OD theo năm với fare, thời lượng và quãng đường trung bình."""
    od = od.assign(year=od.period.str[:4].astype(int))
    cols = ["trips", "n_fare", "fare_sum", "revenue", "n_duration", "minutes", "miles"]
    out = od.groupby(["year", "pu_location_id", "do_location_id"])[cols].sum().reset_index()
    return out.assign(
        avg_fare=out.fare_sum / out.n_fare,
        avg_minutes=out.minutes / out.n_duration,
        avg_miles=out.miles / out.n_duration,
    )


def net_flow(zh: pd.DataFrame) -> pd.DataFrame:
    """Dòng xe ròng (trả − đón) trung bình mỗi ngày theo zone × loại ngày × giờ."""
    zh = zh.assign(day_type=np.where(zh.day_of_week <= 5, "weekday", "weekend"))
    days = zh.drop_duplicates("date").assign(
        day_type=lambda d: np.where(d.date.dt.day_of_week < 5, "weekday", "weekend")
    )
    n_days = days.groupby("day_type").size()
    g = zh.groupby(["zone_id", "day_type", "hour"])[["pickups", "dropoffs"]].sum().reset_index()
    per_day = g.day_type.map(n_days).astype("float64")
    return g.assign(
        avg_pickups=g.pickups / per_day,
        avg_dropoffs=g.dropoffs / per_day,
        avg_net=(g.dropoffs - g.pickups) / per_day,
    )


def profile_168h(zh: pd.DataFrame, min_trips: int = 1000) -> pd.DataFrame:
    """Profile 168 giờ (thứ × giờ) chuẩn hoá theo tổng của zone, chỉ zone đủ chuyến."""
    slot = (zh.day_of_week - 1) * 24 + zh.hour
    wide = zh.assign(slot=slot).pivot_table(
        index="zone_id", columns="slot", values="pickups", aggfunc="sum", fill_value=0
    )
    wide = wide.reindex(columns=range(168), fill_value=0)
    wide = wide.loc[wide.sum(axis=1) >= min_trips]
    return wide.div(wide.sum(axis=1), axis=0)


def kmeans(x: np.ndarray, k: int, seed: int = 0, iters: int = 100) -> np.ndarray:
    """k-means (Lloyd, khởi tạo k-means++) cố định seed để tái lập."""
    rng = np.random.default_rng(seed)
    centers = [x[rng.integers(len(x))]]
    for _ in range(1, k):
        d = np.min([((x - c) ** 2).sum(axis=1) for c in centers], axis=0)
        centers.append(x[rng.choice(len(x), p=d / d.sum())])
    centers = np.array(centers)
    labels = np.zeros(len(x), dtype=int)
    for _ in range(iters):
        labels = ((x[:, None, :] - centers[None]) ** 2).sum(axis=2).argmin(axis=1)
        new = np.array(
            [x[labels == j].mean(axis=0) if (labels == j).any() else centers[j] for j in range(k)]
        )
        if np.allclose(new, centers):
            break
        centers = new
    return labels


def zone_clusters(profiles: pd.DataFrame, zy: pd.DataFrame, k: int = 5) -> pd.DataFrame:
    """Gán cụm cho zone theo profile 168h, kèm đặc trưng mô tả để đặt tên cụm."""
    labels = kmeans(profiles.to_numpy(), k)
    p = profiles.to_numpy()
    slots = np.arange(168)
    weekend = slots >= 120
    night = np.isin(slots % 24, [22, 23, 0, 1, 2, 3, 4])
    morning = np.isin(slots % 24, [7, 8, 9]) & ~weekend
    evening = np.isin(slots % 24, [17, 18, 19]) & ~weekend
    meta = zy.drop_duplicates("zone_id").set_index("zone_id")[["borough", "zone", "area"]]
    out = pd.DataFrame(
        {
            "zone_id": profiles.index,
            "cluster": labels,
            "weekend_share": p[:, weekend].sum(axis=1),
            "night_share": p[:, night].sum(axis=1),
            "weekday_am_share": p[:, morning].sum(axis=1),
            "weekday_pm_share": p[:, evening].sum(axis=1),
            "peak_slot": p.argmax(axis=1),
        }
    )
    return out.join(meta, on="zone_id")
