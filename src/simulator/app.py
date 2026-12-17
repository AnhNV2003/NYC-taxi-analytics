"""Simulator service: G1 Curb REST, G2 CMT file drop, G3 Myle/Helix SSE, G4 TLC portal.

Chạy: `uvicorn simulator.app:app --port 8000`, sau khi đã `python -m simulator.build`.
"""

from __future__ import annotations

import asyncio
import json
import os
import random
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from functools import lru_cache

import pandas as pd
from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response
from sse_starlette.sse import EventSourceResponse

from simulator import formats
from simulator.clock import VirtualClock
from simulator.config import SimConfig, load_config
from simulator.store import SourceStore, decode_cursor, encode_cursor, load_portal

CMT_RE_PREFIX = "cmt_trips_"


def create_app(
    cfg: SimConfig | None = None, clock: VirtualClock | None = None, api_key: str | None = None
) -> FastAPI:
    cfg = cfg or load_config()
    api_key = api_key or os.environ.get("SIM_API_KEY", "dev-key")
    at = os.environ.get("SIM_CLOCK_START")
    clock_file = cfg.store_dir / "clock.json" if clock is None else None
    clock = clock or VirtualClock.load_or_start(
        clock_file,
        cfg.start,
        cfg.publish_end,
        cfg.speedup,
        datetime.fromisoformat(at) if at else None,
    )
    stores = {s: SourceStore(cfg.store_dir, s) for s in ("curb", "cmt", "mh")}
    http = cfg["http"]
    retention = {k: timedelta(hours=v) for k, v in cfg["retention_hours"].items()}
    curb_v3_from = datetime.fromisoformat(cfg["curb_v3_from"])
    portal_v2_from = datetime.fromisoformat(cfg["portal_layout_v2_from"])
    rng = random.Random()

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        yield
        if clock_file:
            clock.pause(clock_file)

    app = FastAPI(title="NYC taxi source simulator", lifespan=lifespan)

    def flaky() -> None:
        """Sự cố giao thức ngẫu nhiên: 429 kèm Retry-After, 5xx."""
        u = rng.random()
        if u < http["rate_429"]:
            raise HTTPException(
                429, "rate limited", {"Retry-After": str(http["retry_after_seconds"])}
            )
        if u < http["rate_429"] + http["rate_5xx"]:
            raise HTTPException(rng.choice([500, 502, 503]), "upstream error")

    def check_key(key: str | None) -> None:
        if key != api_key:
            raise HTTPException(401, "invalid or missing API key")

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok"}

    @app.get("/clock")
    def get_clock() -> dict:
        return clock.to_dict()

    # ------------------------------------------------------------ G1 Curb REST
    @app.get("/curb/{api_version}/trips")
    def curb_trips(
        api_version: str,
        cursor: str | None = None,
        limit: int = Query(http["page_size"], ge=1, le=http["max_page_size"]),
        from_: datetime | None = Query(None, alias="from"),
        to: datetime | None = None,
        updated_since: datetime | None = None,
        x_api_key: str | None = Header(None),
    ) -> JSONResponse:
        check_key(x_api_key)
        now = clock.now()
        current = "v3" if now >= curb_v3_from else "v2"
        if api_version != current:
            if api_version == "v2":
                raise HTTPException(410, {"error": "deprecated", "use": "/curb/v3/trips"})
            raise HTTPException(404, "unknown api version")
        flaky()
        lower = max(now - retention["curb"], from_ or datetime.min)
        upper = min(now, to or now)
        after = decode_cursor(cursor) if cursor else None

        def corrections(frame):
            return (frame["version"] > 1) & (frame["updated_at"] >= updated_since)

        df = stores["curb"].window(
            lower,
            upper,
            after,
            limit + 1,
            predicate=corrections if updated_since is not None else None,
        )
        has_more = len(df) > limit
        df = df.head(limit)
        if df.empty:
            next_cursor = cursor
        else:
            last = df.iloc[-1]
            next_cursor = encode_cursor(last["available_at"], last["rec_key"])
        items = [formats.curb_item(r, current) for r in df.to_dict("records")]
        return JSONResponse(
            {
                "api_version": current,
                "request_id": str(uuid.uuid4()),
                "server_host": f"curb-api-{rng.randint(1, 6)}",
                "latency_ms": rng.randint(5, 120),
                "data": items,
                "next_cursor": next_cursor,
                "has_more": has_more,
                "_links": {"next": f"/curb/{current}/trips?cursor={next_cursor}"},
            }
        )

    # ------------------------------------------------------------ G2 CMT file drop
    minutes = cfg["cmt_file_minutes"]

    def cmt_name(end: datetime) -> str:
        return f"{CMT_RE_PREFIX}{end:%Y%m%d_%H%M}.csv.gz"

    def cmt_end(name: str) -> datetime:
        stem = name.removeprefix(CMT_RE_PREFIX).split(".")[0]
        return datetime.strptime(stem, "%Y%m%d_%H%M")

    def resubmitted(name: str) -> bool:
        return formats.unit(name, "resubmit") < 0.02

    @lru_cache(maxsize=256)
    def cmt_file(name: str, revision: int, partial: bool) -> bytes:
        end = cmt_end(name)
        rows = stores["cmt"].window(end, end)
        if partial:
            rows = rows.head(len(rows) // 2)
        return formats.cmt_csv(rows, f"{name}#{revision}")

    @app.get("/cmt/files")
    def cmt_listing() -> list[dict]:
        flaky()
        now = clock.now()
        step = timedelta(minutes=minutes)
        end = pd.Timestamp(now).floor(f"{minutes}min").to_pydatetime()
        first = max(cfg.start + step, now - retention["cmt"])
        out = []
        t = end
        while t >= first:
            name = cmt_name(t)
            rev = 2 if resubmitted(name) and now >= t + timedelta(hours=1) else 1
            modified = t + timedelta(hours=1) if rev == 2 else t
            out.append({"name": name, "revision": rev, "modified": modified.isoformat()})
            t -= step
        nxt = end + step
        if nxt <= cfg.publish_end:
            out.append({"name": cmt_name(nxt) + ".tmp", "revision": 1, "modified": now.isoformat()})
        return sorted(out, key=lambda f: f["name"])

    @app.get("/cmt/files/{name}")
    def cmt_download(name: str) -> Response:
        flaky()
        now = clock.now()
        partial = name.endswith(".tmp")
        try:
            end = cmt_end(name)
        except ValueError as exc:
            raise HTTPException(404, "no such file") from exc
        if (not partial and end > now) or end <= now - retention["cmt"]:
            raise HTTPException(404, "no such file")
        rev = 2 if resubmitted(name) and now >= end + timedelta(hours=1) else 1
        data = cmt_file(name.removesuffix(".tmp"), rev, partial)
        return Response(data, media_type="application/gzip", headers={"X-Revision": str(rev)})

    # ------------------------------------------------------------ G3 Myle/Helix SSE
    @app.get("/push/stream")
    async def push_stream(request: Request, last_event_id: str | None = Header(None)):
        replay_from = clock.now() - retention["mh"]
        after = decode_cursor(last_event_id) if last_event_id else None
        notice = None
        if after is not None and after[0].to_pydatetime() < replay_from:
            notice = json.dumps(
                {
                    "reason": "replay window exceeded",
                    "gap_start": after[0].isoformat(),
                    "gap_end": replay_from.isoformat(),
                }
            )
        if after is None or notice:
            after = (pd.Timestamp(replay_from), "")
        lo, hi = http["sse_disconnect_events"]
        budget = rng.randint(lo, hi)

        async def events():
            nonlocal after
            sent = 0
            if notice:
                yield {"event": "system_notice", "data": notice}
            beat = 0
            while sent < budget and not await request.is_disconnected():
                now = clock.now()
                df = stores["mh"].window(replay_from, now, after, 500)
                for r in df.to_dict("records"):
                    cursor = encode_cursor(r["available_at"], r["rec_key"])
                    yield {"event": "trip", "id": cursor, "data": formats.mh_trip_event(r)}
                    after = (r["available_at"], r["rec_key"])
                    sent += 1
                beat += 1
                if beat % 4 == 0 and len(df) < 500:
                    # Đã gửi hết đến mốc now, cả khi cửa sổ không có chuyến.
                    after = (pd.Timestamp(now), "\uffff")
                    yield {
                        "event": "heartbeat",
                        "data": now.isoformat(),
                        "id": encode_cursor(*after),
                    }
                if rng.random() < 0.1:
                    status = {"driver": f"d{rng.randint(1, 99)}", "status": "idle"}
                    yield {"event": "driver_status", "data": json.dumps(status)}
                if clock.now() >= cfg.publish_end and df.empty:
                    yield {"event": "system_notice", "data": "simulation finished"}
                    await asyncio.sleep(5)
                await asyncio.sleep(0.5)

        return EventSourceResponse(events(), ping=15)

    # ------------------------------------------------------------ G4 portal
    hourly = load_portal(cfg.store_dir)
    per_page = 50

    @app.get("/portal/", response_class=HTMLResponse)
    def portal(page: int = Query(1, ge=1), hour: datetime | None = None) -> str:
        flaky()
        now = clock.now()
        latest = pd.Timestamp(now).floor("h") - pd.Timedelta(hours=1)
        target = pd.Timestamp(hour).floor("h") if hour else latest
        if target > latest or target < latest - pd.Timedelta(hours=72):
            raise HTTPException(404, "hour not published")
        rows = hourly[hourly["hour"] == target].sort_values("zone")
        pages = max(1, -(-len(rows) // per_page))
        chunk = rows.iloc[(page - 1) * per_page : page * per_page]
        recent = stores["curb"].window(now - timedelta(minutes=30), now)
        recent = recent[recent["version"] == 1].tail(20) if not recent.empty else recent
        layout = 2 if now >= portal_v2_from else 1
        return formats.portal_page(target.to_pydatetime(), chunk, recent, page, pages, layout)

    return app


def __getattr__(name: str):
    # `uvicorn simulator.app:app` tạo app khi được gọi, không tạo lúc import (test dùng create_app)
    if name == "app":
        return create_app()
    raise AttributeError(name)
