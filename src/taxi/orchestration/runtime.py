"""Tác vụ O2 chạy trong worker."""

import os
from datetime import UTC, datetime, timedelta

import requests

from taxi import es as esu


def virtual_hour():
    url = os.environ.get("SIM_URL", "http://simulator:8000")
    response = requests.get(f"{url.rstrip('/')}/clock", timeout=10)
    response.raise_for_status()
    value = datetime.fromisoformat(response.json()["virtual_now"])
    if value.tzinfo:
        value = value.astimezone(esu.NY)
    return value.replace(minute=0, second=0, microsecond=0, tzinfo=None)


def compute_cutoff(batch_id, requested=""):
    from elasticsearch import NotFoundError

    from taxi.jobs.b4_publish import ensure_runs_index

    es = esu.client()
    ensure_runs_index(es)
    try:
        return es.get(index="batch-runs", id=batch_id)["_source"]["batch_cutoff"]
    except NotFoundError:
        pass
    hours = float(os.environ.get("BATCH_LATENESS", "6"))
    if hours < 0 or not hours.is_integer():
        raise ValueError("BATCH_LATENESS phải là số giờ nguyên không âm")
    safe = virtual_hour() - timedelta(hours=hours)
    candidate = datetime.fromisoformat(requested) if requested else safe
    if candidate.tzinfo:
        candidate = candidate.astimezone(esu.NY).replace(tzinfo=None)
    if candidate > safe or candidate.minute or candidate.second or candidate.microsecond:
        raise ValueError("Cutoff phải là giờ tròn và nằm trước mốc chờ dữ liệu đến muộn")
    cutoff = candidate.replace(tzinfo=esu.NY).isoformat()
    try:
        state = es.get(index="lambda-state", id="zone-demand")["_source"]
    except NotFoundError:
        state = {}
    if state and datetime.fromisoformat(state["batch_cutoff"]) > datetime.fromisoformat(cutoff):
        raise ValueError("Cutoff mới sớm hơn mốc đang phục vụ")
    es.update(
        index="batch-runs",
        id=batch_id,
        doc_as_upsert=True,
        doc={
            "run_id": batch_id,
            "batch_cutoff": cutoff,
            "status": "running",
            "started_at": datetime.now(UTC).isoformat(),
        },
    )
    return cutoff


def record_task(context):
    ti = context["ti"]
    failed = ti.state == "failed"
    finished = ti.end_date or datetime.now(UTC)
    duration = round((finished - ti.start_date).total_seconds(), 3) if ti.start_date else None
    doc = {"step_durations_s": {ti.task_id: duration}}
    if failed or ti.task_id == "o6_evaluate_model":
        doc.update(
            status="failed" if failed else "success", finished_at=datetime.now(UTC).isoformat()
        )
    if failed:
        doc["error"] = f"{ti.task_id}: {context.get('exception', '')}"[:2000]
    esu.client().update(
        index="batch-runs", id=context["run_id"], doc=doc, doc_as_upsert=True, retry_on_conflict=5
    )


def evaluate(batch_id, cutoff, enabled=False):
    if str(enabled).lower() != "true":
        return
    from taxi.ml import models
    from taxi.ml.data import gold_hourly
    from taxi.ml.features import HISTORY_HOURS, build_features, complete_grid

    end = datetime.fromisoformat(cutoff).astimezone(esu.NY).replace(tzinfo=None)
    start = end - timedelta(hours=HISTORY_HOURS + 24)
    series = gold_hourly(start, end)
    grid = complete_grid(series, start, end, zones=[z for z in esu.zones() if z < 264])
    model, meta = models.current()
    features = build_features(grid)
    metrics = models.evaluate(model, features[features.hour >= end - timedelta(days=1)])
    esu.client().index(
        index="ml-eval",
        id=batch_id,
        document={
            "run_id": batch_id,
            "batch_cutoff": cutoff,
            "model_version": meta["version"],
            **metrics,
        },
    )


def forecast(issue):
    from taxi.jobs.ml_forecast import step

    es = esu.client()
    esu.ensure_templates(es)
    step(es, datetime.fromisoformat(issue), 3)


def forecast_hour():
    return virtual_hour().isoformat()


def retrain():
    from taxi.jobs.ml_train import run

    state = esu.client().get(index="lambda-state", id="zone-demand")["_source"]
    end = datetime.fromisoformat(state["batch_cutoff"]).astimezone(esu.NY).replace(tzinfo=None)
    run(os.getenv("ML_MODEL", "baseline"), end, 12, 2, False)


def handoff(batch_id, cutoff):
    from serving.handoff import handoff as apply_handoff

    apply_handoff(esu.client(), cutoff, batch_id, 7)
