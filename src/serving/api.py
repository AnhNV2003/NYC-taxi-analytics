"""O5: query API hợp nhất batch + real-time theo `lambda-state`.

Chạy: `uvicorn serving.api:app --port 8001`. Mọi thời gian vào/ra là ISO; không kèm offset thì hiểu
là giờ New York. Mỗi kết quả kèm `served_from` cho từng khoảng (batch | realtime).
"""

from __future__ import annotations

from datetime import datetime

from elasticsearch import NotFoundError
from fastapi import FastAPI, HTTPException, Query

from serving.handoff import STATE_INDEX
from taxi import es as esu

app = FastAPI(title="NYC taxi serving API")

BATCH_DEMAND = "batch-zone_hourly_demand"
REALTIME_DEMAND = "realtime-zone-demand"
BATCH_KPI = "batch-daily_kpi"
FORECAST = "ml-demand-forecast"
DISPATCH = "dispatch-recommendations"
DEMAND_FIELDS = [
    "zone_id",
    "borough",
    "zone_name",
    "window_start",
    "window_end",
    "grain",
    "pickups",
    "dropoffs",
    "revenue",
    "avg_fare",
    "avg_distance",
    "avg_duration_min",
]


def parse_time(text: str) -> datetime:
    ts = datetime.fromisoformat(text)
    return ts if ts.tzinfo else ts.replace(tzinfo=esu.NY)


def serving_state(es, view: str = "zone-demand") -> dict:
    try:
        return es.get(index=STATE_INDEX, id=view)["_source"]
    except NotFoundError:
        return {}


def state_cutoff(state: dict) -> datetime | None:
    return datetime.fromisoformat(state["batch_cutoff"]) if state else None


def split(
    start: datetime, end: datetime, cut: datetime | None
) -> list[tuple[str, datetime, datetime]]:
    """[start, end) -> các khoảng (layer, from, to) theo mốc cutoff."""
    if cut is None:
        return [("realtime", start, end)]
    parts = []
    if start < cut:
        parts.append(("batch", start, min(end, cut)))
    if end > cut:
        parts.append(("realtime", max(start, cut), end))
    return parts


def _search(es, index: str, filters: list[dict], fields: list[str], limit: int) -> list[dict]:
    res = es.search(
        index=index,
        size=limit,
        query={"bool": {"filter": filters}},
        sort=["window_start", "zone_id"] if "zone_id" in fields else ["window_start"],
        source=fields,
        ignore_unavailable=True,
    )
    return [h["_source"] for h in res["hits"]["hits"]]


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "es": esu.client().ping()}


@app.get("/lambda/state")
def lambda_state() -> list[dict]:
    es = esu.client()
    if not es.indices.exists(index=STATE_INDEX):
        return []
    res = es.search(index=STATE_INDEX, size=100)
    return [h["_source"] for h in res["hits"]["hits"]]


@app.get("/demand")
def demand(
    start: str = Query(alias="from"),
    end: str = Query(alias="to"),
    zone: int | None = None,
    grain: str = Query("1h", pattern="^(1h|5m)$"),
    limit: int = Query(5000, ge=1, le=10000),
) -> dict:
    es = esu.client()
    lo, hi = parse_time(start), parse_time(end)
    if hi <= lo:
        raise HTTPException(400, "`to` phải sau `from`")
    # batch chỉ có độ mịn 1 giờ
    state = serving_state(es)
    parts = split(lo, hi, state_cutoff(state)) if grain == "1h" else [("realtime", lo, hi)]
    rows, served = [], []
    for layer, a, b in parts:
        filters = [
            {"range": {"window_start": {"gte": a.isoformat(), "lt": b.isoformat()}}},
            {"term": {"grain": grain}},
        ]
        if zone is not None:
            filters.append({"term": {"zone_id": zone}})
        index = state.get("batch_index", BATCH_DEMAND) if layer == "batch" else REALTIME_DEMAND
        got = _search(es, index, filters, DEMAND_FIELDS, limit - len(rows))
        rows += [{**r, "served_from": layer} for r in got]
        served.append(
            {"layer": layer, "from": a.isoformat(), "to": b.isoformat(), "rows": len(got)}
        )
    return {"served_from": served, "rows": rows}


@app.get("/kpi")
def kpi(start: str = Query(alias="from"), end: str = Query(alias="to")) -> dict:
    """KPI theo ngày: batch-daily_kpi trước cutoff, cộng từ realtime-zone-demand sau cutoff."""
    es = esu.client()
    lo, hi = parse_time(start), parse_time(end)
    if hi <= lo:
        raise HTTPException(400, "`to` phải sau `from`")
    out, served = [], []
    state = serving_state(es)
    for layer, a, b in split(lo, hi, state_cutoff(state)):
        rng = {"range": {"window_start": {"gte": a.isoformat(), "lt": b.isoformat()}}}
        if layer == "batch":
            got = _search(
                es,
                state.get("kpi_index", BATCH_KPI),
                [rng],
                ["date", "trips", "revenue", "avg_fare", "avg_distance", "avg_duration_min"],
                1000,
            )
        else:
            res = es.search(
                index=REALTIME_DEMAND,
                size=0,
                query={"bool": {"filter": [rng, {"term": {"grain": "1h"}}]}},
                aggs={
                    "d": {
                        "date_histogram": {
                            "field": "window_start",
                            "calendar_interval": "day",
                            "time_zone": "America/New_York",
                        },
                        "aggs": {
                            "trips": {"sum": {"field": "pickups"}},
                            "revenue": {"sum": {"field": "revenue"}},
                        },
                    }
                },
                ignore_unavailable=True,
            )
            buckets = res.get("aggregations", {}).get("d", {}).get("buckets", [])
            got = [
                {
                    "date": b["key_as_string"][:10],
                    "trips": int(b["trips"]["value"]),
                    "revenue": round(b["revenue"]["value"], 2),
                }
                for b in buckets
            ]
        out += [{**r, "served_from": layer} for r in got]
        served.append(
            {"layer": layer, "from": a.isoformat(), "to": b.isoformat(), "rows": len(got)}
        )
    return {"served_from": served, "rows": out}


def _latest(es, index: str) -> str | None:
    res = es.search(
        index=index,
        size=0,
        aggs={"m": {"max": {"field": "forecast_made_at"}}},
        ignore_unavailable=True,
    )
    value = res.get("aggregations", {}).get("m", {}).get("value_as_string")
    return value


@app.get("/forecast")
def forecast(zone: int | None = None, horizon: int | None = Query(None, ge=1, le=3)) -> dict:
    es = esu.client()
    made = _latest(es, FORECAST)
    if made is None:
        return {"forecast_made_at": None, "rows": []}
    filters = [{"term": {"forecast_made_at": made}}]
    if zone is not None:
        filters.append({"term": {"zone_id": zone}})
    if horizon is not None:
        filters.append({"term": {"horizon": horizon}})
    res = es.search(
        index=FORECAST,
        size=1000,
        query={"bool": {"filter": filters}},
        sort=[{"horizon": "asc"}, {"rank": "asc"}],
    )
    return {"forecast_made_at": made, "rows": [h["_source"] for h in res["hits"]["hits"]]}


@app.get("/dispatch/top")
@app.get("/dispatch")
def dispatch() -> dict:
    """A4: top-10 zone nên điều xe tới trong giờ tới (lần dự báo mới nhất)."""
    es = esu.client()
    made = _latest(es, DISPATCH)
    if made is None:
        return {"forecast_made_at": None, "rows": []}
    res = es.search(
        index=DISPATCH, size=10, query={"term": {"forecast_made_at": made}}, sort=[{"rank": "asc"}]
    )
    return {"forecast_made_at": made, "rows": [h["_source"] for h in res["hits"]["hits"]]}
