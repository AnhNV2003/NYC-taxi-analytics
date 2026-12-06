"""Vòng phản hồi ML theo giờ ảo:
- O8: dự báo pickups 1-3 giờ tới cho mọi zone bằng model đang phục vụ -> ES `ml-demand-forecast`.
- A4: top-10 zone nên điều xe tới trong giờ tới -> ES `dispatch-recommendations`.
- O6: khi số thực tế của một giờ đã ổn định (sau `--settle-hours`), chấm điểm dự báo của giờ đó
  -> cập nhật `actual` trong `ml-demand-forecast` và ghi MAE/WAPE vào `ml-forecast-error`.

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
from taxi.ml.data import serving_hourly
from taxi.ml.features import HISTORY_HOURS, HORIZONS, build_features, complete_grid

log = logging.getLogger("ml_forecast")

FORECAST_INDEX = "ml-demand-forecast"
SCORE_INDEX = "ml-forecast-error"
DISPATCH_INDEX = "dispatch-recommendations"
TOP_N = 10


def zone_ids() -> list[int]:
    return [z for z in esu.zones() if z < 264]


def forecast(series: pd.DataFrame, issue: datetime, model, meta: dict, now: str) -> list[dict]:
    """Dự báo cho các giờ issue, issue+1h, issue+2h từ dữ liệu tới hết giờ issue-1h."""
    last = issue - timedelta(hours=1)
    start = last - timedelta(hours=HISTORY_HOURS)
    grid = complete_grid(series, start, issue, zones=zone_ids())
    feats = build_features(grid)
    row = feats[feats["hour"] == last].reset_index(drop=True)
    pred = np.clip(model.predict(row), 0, None)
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


def dispatch(docs: list[dict]) -> list[dict]:
    """A4: top-N zone theo dự báo giờ tới; kèm mức tăng so với cùng giờ 4 tuần trước."""
    next_hour = sorted((d for d in docs if d["horizon"] == 1), key=lambda d: d["rank"])[:TOP_N]
    out = []
    for d in next_hour:
        lift = d["predicted"] / d["baseline"] if d["baseline"] else None
        out.append(
            {
                "_index": DISPATCH_INDEX,
                "_id": f"{d['forecast_made_at'][:13]}-{d['rank']}",
                **{k: v for k, v in d.items() if not k.startswith("_")},
                "lift_vs_baseline": round(lift, 3) if lift else None,
            }
        )
    return out


def score(es, series: pd.DataFrame, target: datetime, now: str) -> dict | None:
    """O6: so dự báo cho giờ `target` với số thực tế, theo từng horizon."""
    actual = complete_grid(series, target, target + timedelta(hours=1), zones=zone_ids())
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
    precision = score_dispatch(es, actual, target, now)
    return {"wape": {s["_id"]: s["wape"] for s in scores}, "precision_at_10": precision}


def score_dispatch(es, actual: dict, target: datetime, now: str) -> float | None:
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
    top = {z for z, _ in sorted(actual.items(), key=lambda kv: -kv[1])[:TOP_N]}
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


def step(es, issue: datetime, settle_hours: int) -> dict:
    """Một giờ ảo: dự báo từ giờ `issue`, chấm điểm giờ `issue - 1 - settle`."""
    now = datetime.now(UTC).isoformat()
    model, meta = models.current()
    target = issue - timedelta(hours=1 + settle_hours)
    start = min(issue - timedelta(hours=1 + HISTORY_HOURS), target)
    series = serving_hourly(es, start, issue)
    docs = forecast(series, issue, model, meta, now)
    helpers.bulk(es, docs, chunk_size=2000)
    helpers.bulk(es, dispatch(docs))
    es.indices.refresh(index=FORECAST_INDEX)
    scored = score(es, series, target, now)
    return {"issue": issue, "forecasts": len(docs), "model": meta["version"], "scored": scored}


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
