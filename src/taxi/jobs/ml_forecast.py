"""Vòng phản hồi ML theo giờ ảo:
- O8: dự báo pickups 1-3 giờ tới cho mọi zone bằng model đang phục vụ -> ES `ml-demand-forecast`.
  Feature dựng bằng cùng `taxi.ml.features` như lúc train; model lỗi thì dùng baseline.
- A4: top-10 zone nên điều xe tới trong giờ tới -> ES `dispatch-recommendations`.
- O6: khi số thực tế của một giờ đã ổn định (sau `--settle-hours`), chấm điểm dự báo của giờ đó
  -> cập nhật `actual` trong `ml-demand-forecast` và ghi MAE/WAPE vào `ml-forecast-error`.
  WAPE h+1 trượt 24 giờ ảo vượt ngưỡng -> cảnh báo `ml-drift-alerts`, xin retrain tối đa
  một lần / 24 giờ ảo cho mỗi model version (DAG `ml_forecast` kích hoạt `ml_retrain`).

Chạy một lần: `python -m taxi.jobs.ml_forecast --at 2023-09-02T10:00`; chạy theo đồng hồ simulator:
`python -m taxi.jobs.ml_forecast --loop`.
"""

from __future__ import annotations

import argparse
import logging
import os
import time
from datetime import UTC, datetime, timedelta

import httpx
import numpy as np
import pandas as pd
from elasticsearch import helpers

from taxi import es as esu
from taxi.ml import models
from taxi.ml.data import ZONE_IDS, serving_context, serving_hourly
from taxi.ml.features import A2_HISTORY_HOURS, HORIZONS, Context, build_features, complete_grid

log = logging.getLogger("ml_forecast")

FORECAST_INDEX = "ml-demand-forecast"
SCORE_INDEX = "ml-forecast-error"
DISPATCH_INDEX = "dispatch-recommendations"
DRIFT_INDEX = "ml-drift-alerts"
TOP_N = 10
DRIFT_WINDOW_HOURS = 24
DRIFT_MIN_HOURS = 12  # ít giờ đã chấm hơn thì chưa kết luận
# ngưỡng = hệ số x WAPE h+1 trên holdout lúc train (thiếu thì dùng DRIFT_DEFAULT)
DRIFT_FACTOR = float(os.getenv("ML_DRIFT_FACTOR", "1.5"))
DRIFT_DEFAULT = 0.25


def predict(model, meta: dict, row: pd.DataFrame) -> tuple[np.ndarray, dict]:
    """Dự báo bằng model đang phục vụ; lỗi (thiếu feature, thiếu thư viện) thì dùng baseline."""
    try:
        return np.clip(model.predict(row), 0, None), meta
    except (KeyError, ValueError, ImportError, AttributeError) as exc:
        log.warning("model %s lỗi, dùng baseline: %s", meta.get("version"), exc)
        return np.clip(models.SameHourBaseline().predict(row), 0, None), dict(models.FALLBACK)


def forecast(
    series: pd.DataFrame, issue: datetime, model, meta: dict, now: str, ctx: Context
) -> list[dict]:
    """Dự báo cho các giờ issue, issue+1h, issue+2h từ dữ liệu có tới mốc issue."""
    last = issue - timedelta(hours=1)
    start = last - timedelta(hours=A2_HISTORY_HOURS)
    grid = complete_grid(series, start, issue, zones=ZONE_IDS)
    feats = build_features(grid, ctx)
    row = feats[feats["hour"] == last].reset_index(drop=True)
    pred, meta = predict(model, meta, row)
    zone_map = esu.zones()
    docs = []
    for i, k in enumerate(HORIZONS):
        target = last + timedelta(hours=k)
        ranks = pd.Series(pred[:, i]).rank(ascending=False, method="first").astype(int)
        for j, zone in enumerate(row["zone_id"]):
            borough, name = zone_map.get(int(zone), ("Unknown", "Unknown"))
            docs.append(
                {
                    "_index": FORECAST_INDEX,
                    "_id": f"{issue:%Y%m%d%H}-{zone}-h{k}",
                    "zone_id": int(zone),
                    "borough": borough,
                    "zone_name": name,
                    "forecast_made_at": esu.iso_ny(issue),
                    "window_start": esu.iso_ny(target),
                    "window_end": esu.iso_ny(target + timedelta(hours=1)),
                    "horizon": k,
                    "predicted": round(float(pred[j, i]), 3),
                    "baseline": round(float(row.loc[j, f"same_hour_4w_h{k}"]), 3),
                    "last_hour": float(row.loc[j, "pickups"]),
                    "rank": int(ranks[j]),
                    "model_name": meta["name"],
                    "model_version": meta["version"],
                    "processed_at": now,
                }
            )
    return docs


def recent_supply(es, issue: datetime) -> dict[int, int]:
    """Số chuyến trả khách theo zone trong 30 phút trước giờ dự báo."""
    result = es.search(
        index="realtime-zone-demand",
        size=0,
        query={
            "bool": {
                "filter": [
                    {"term": {"grain": "5m"}},
                    {
                        "range": {
                            "window_start": {
                                "gte": esu.iso_ny(issue - timedelta(minutes=30)),
                                "lt": esu.iso_ny(issue),
                            }
                        }
                    },
                ]
            }
        },
        aggs={
            "zones": {
                "terms": {"field": "zone_id", "size": 265},
                "aggs": {"supply": {"sum": {"field": "dropoffs"}}},
            }
        },
    )
    return {b["key"]: int(b["supply"]["value"]) for b in result["aggregations"]["zones"]["buckets"]}


def dispatch(docs: list[dict], supply: dict[int, int]) -> list[dict]:
    """Xếp zone theo nhu cầu giờ tới trừ số xe vừa trả khách."""
    candidates = [d for d in docs if d["horizon"] == 1]
    candidates.sort(key=lambda d: (supply.get(d["zone_id"], 0) - d["predicted"], d["zone_id"]))
    out = []
    for rank, d in enumerate(candidates[:TOP_N], 1):
        lift = d["predicted"] / d["baseline"] if d["baseline"] else None
        out.append(
            {
                "_index": DISPATCH_INDEX,
                "_id": f"{d['forecast_made_at'][:13]}-{rank}",
                **{k: v for k, v in d.items() if not k.startswith("_")},
                "rank": rank,
                "supply_30m": supply.get(d["zone_id"], 0),
                "expected_gap": d["predicted"] - supply.get(d["zone_id"], 0),
                "lift_vs_baseline": round(lift, 3) if lift else None,
            }
        )
    return out


def score(es, series: pd.DataFrame, target: datetime, now: str) -> dict | None:
    """O6: so dự báo cho giờ `target` với số thực tế, theo từng horizon."""
    actual = complete_grid(series, target, target + timedelta(hours=1), zones=ZONE_IDS)
    actual = dict(zip(actual["zone_id"], actual["pickups"], strict=True))
    hits = list(
        helpers.scan(
            es,
            index=FORECAST_INDEX,
            query={"query": {"term": {"window_start": esu.iso_ny(target)}}},
            ignore_unavailable=True,
        )
    )
    if not hits:
        return None
    updates, by_h = [], {}
    for h in hits:
        src = h["_source"]
        y = float(actual.get(src["zone_id"], 0.0))
        err = abs(src["predicted"] - y)
        updates.append(
            {
                "_op_type": "update",
                "_index": FORECAST_INDEX,
                "_id": h["_id"],
                "doc": {"actual": y, "abs_error": round(err, 3), "scored_at": now},
            }
        )
        key = (src["horizon"], src["model_name"], src["model_version"])
        acc = by_h.setdefault(key, [0, 0.0, 0.0, 0.0])
        acc[0] += 1
        acc[1] += err
        acc[2] += y
        acc[3] += src["predicted"]
    helpers.bulk(es, updates)
    scores = []
    for (k, name, version), (n, err, y, p) in by_h.items():
        scores.append(
            {
                "_index": SCORE_INDEX,
                "_id": f"{target:%Y%m%d%H}-h{k}-{version}",
                "window_start": esu.iso_ny(target),
                "horizon": k,
                "model_name": name,
                "model_version": version,
                "zones": n,
                "mae": round(err / n, 4),
                "wape": round(err / y, 4) if y else None,
                "actual_total": y,
                "predicted_total": round(p, 2),
                "processed_at": now,
            }
        )
    helpers.bulk(es, scores)
    precision = score_dispatch(
        es,
        actual,
        target,
        now,
        {
            h["_source"]["zone_id"]: h["_source"].get("supply_30m", 0)
            for h in hits
            if h["_source"]["horizon"] == 1
        },
    )
    return {"wape": {s["_id"]: s["wape"] for s in scores}, "precision_at_10": precision}


def score_dispatch(es, actual: dict, target: datetime, now: str, supply: dict) -> float | None:
    """precision@10: tỉ lệ zone được khuyến nghị cho giờ `target` nằm trong top-10 thực tế."""
    hits = list(
        helpers.scan(
            es,
            index=DISPATCH_INDEX,
            query={"query": {"term": {"window_start": esu.iso_ny(target)}}},
            ignore_unavailable=True,
        )
    )
    if not hits:
        return None
    top = {
        z
        for z, _ in sorted(actual.items(), key=lambda kv: (supply.get(kv[0], 0) - kv[1], kv[0]))[
            :TOP_N
        ]
    }
    precision = sum(h["_source"]["zone_id"] in top for h in hits) / TOP_N
    helpers.bulk(
        es,
        (
            {
                "_op_type": "update",
                "_index": DISPATCH_INDEX,
                "_id": h["_id"],
                "doc": {
                    "actual": float(actual.get(h["_source"]["zone_id"], 0.0)),
                    "in_actual_top10": h["_source"]["zone_id"] in top,
                    "precision_at_10": precision,
                    "scored_at": now,
                },
            }
            for h in hits
        ),
    )
    return precision


def drift_limit(meta: dict) -> float:
    base = (meta.get("metrics") or {}).get("wape_h1")
    return round(DRIFT_FACTOR * base, 4) if base else DRIFT_DEFAULT


def rolling_wape(scores: list[dict]) -> tuple[float | None, int]:
    """WAPE gộp từ các giờ đã chấm: tổng sai số tuyệt đối / tổng thực tế."""
    err = sum(s["mae"] * s["zones"] for s in scores)
    actual = sum(s["actual_total"] for s in scores)
    return (round(err / actual, 4) if actual else None), len(scores)


def drift(es, target: datetime, meta: dict, now: str, can_retrain: bool = False) -> dict | None:
    """O6: WAPE h+1 trượt 24 giờ ảo của model đang phục vụ; vượt ngưỡng thì ghi cảnh báo.

    Chỉ nơi kích hoạt được `ml_retrain` (DAG) mới truyền `can_retrain`. Service `forecast` cập nhật
    cùng document nhưng không đụng tới `retrain_requested`, nên không chặn hay xoá yêu cầu của DAG.
    """
    version = meta.get("version")
    lo = target - timedelta(hours=DRIFT_WINDOW_HOURS - 1)
    query = {
        "bool": {
            "filter": [
                {"term": {"horizon": 1}},
                {"term": {"model_version": version}},
                {"range": {"window_start": {"gte": esu.iso_ny(lo), "lte": esu.iso_ny(target)}}},
            ]
        }
    }
    hits = helpers.scan(es, index=SCORE_INDEX, query={"query": query}, ignore_unavailable=True)
    wape, hours = rolling_wape([h["_source"] for h in hits if h["_source"].get("actual_total")])
    if wape is None or hours < DRIFT_MIN_HOURS:
        return None
    limit = drift_limit(meta)
    result = {"wape_24h": wape, "limit": limit, "hours": hours, "breach": wape > limit}
    result["retrain"] = False
    if result["breach"]:
        doc = {
            "window_start": esu.iso_ny(target),
            "model_name": meta.get("name", meta.get("spec")),
            "model_version": version,
            "wape_24h": wape,
            "limit": limit,
            "hours": hours,
            "processed_at": now,
        }
        if can_retrain:
            # không tính giờ `target`: task Airflow chạy lại cùng giờ vẫn ra cùng kết quả
            window = {
                "gt": esu.iso_ny(target - timedelta(hours=24)),
                "lt": esu.iso_ny(target),
            }
            recent = {
                "bool": {
                    "filter": [
                        {"term": {"model_version": version}},
                        {"term": {"retrain_requested": True}},
                        {"range": {"window_start": window}},
                    ]
                }
            }
            asked = es.count(index=DRIFT_INDEX, query=recent, ignore_unavailable=True)["count"]
            result["retrain"] = doc["retrain_requested"] = asked == 0
        es.update(
            index=DRIFT_INDEX,
            id=f"{target:%Y%m%d%H}-{version}",
            doc=doc,
            doc_as_upsert=True,
            retry_on_conflict=3,
        )
        log.warning("O6: WAPE 24h %.3f > %.3f (model %s)", wape, limit, version)
    return result


def step(es, issue: datetime, settle_hours: int, can_retrain: bool = False) -> dict:
    """Một giờ ảo: dự báo từ giờ `issue`, chấm điểm giờ `issue - 1 - settle`."""
    now = datetime.now(UTC).isoformat()
    model, meta = models.current()
    target = issue - timedelta(hours=1 + settle_hours)
    start = min(issue - timedelta(hours=1 + A2_HISTORY_HOURS), target)
    series = serving_hourly(es, start, issue)
    docs = forecast(series, issue, model, meta, now, serving_context(es, issue))
    supply = recent_supply(es, issue)
    for doc in docs:
        if doc["horizon"] == 1:
            doc["supply_30m"] = supply.get(doc["zone_id"], 0)
    helpers.bulk(es, docs, chunk_size=2000)
    helpers.bulk(es, dispatch(docs, supply))
    es.indices.refresh(index=FORECAST_INDEX)
    scored = score(es, series, target, now)
    version = docs[0]["model_version"] if docs else meta["version"]
    watch = drift(es, target, meta, now, can_retrain) if scored else None
    return {
        "issue": issue,
        "forecasts": len(docs),
        "model": version,
        "scored": scored,
        "drift": watch,
    }


def virtual_now() -> datetime:
    url = os.environ.get("SIM_URL", "http://localhost:8000")
    resp = httpx.get(f"{url}/clock", timeout=10)
    resp.raise_for_status()
    return datetime.fromisoformat(resp.json()["virtual_now"])


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--at", help="giờ phát hành dự báo (New York), mặc định = giờ ảo")
    parser.add_argument("--loop", action="store_true", help="chạy theo đồng hồ simulator")
    parser.add_argument("--settle-hours", type=int, default=3)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    logging.getLogger("elastic_transport").setLevel(logging.WARNING)
    es = esu.client()
    esu.ensure_templates(es)
    if not args.loop:
        at = datetime.fromisoformat(args.at) if args.at else virtual_now()
        log.info("%s", step(es, at.replace(minute=0, second=0, microsecond=0), args.settle_hours))
        return
    done = None
    while True:
        try:
            issue = virtual_now().replace(minute=0, second=0, microsecond=0)
            if issue != done:
                log.info("%s", step(es, issue, args.settle_hours))
                done = issue
        except (httpx.HTTPError, OSError) as exc:
            log.warning("bỏ qua vòng này: %s", exc)
        time.sleep(5)


if __name__ == "__main__":
    main()
