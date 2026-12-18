"""Kiểm kê bronze và dọn các phiên bản đã ngừng phục vụ."""

import json
from datetime import datetime, timedelta

from pyarrow import fs

from taxi import es as esu
from taxi.storage import STATE, key, object_store

TRIPS = "realtime-trips"


def check_bronze():
    store = object_store()
    path = key(STATE, "o2-bronze-inventory.json")
    current = {
        f.path: [f.size, f.mtime_ns]
        for f in store.get_file_info(fs.FileSelector(key("bronze"), recursive=True))
        if f.is_file and not any(p.startswith((".", "_")) for p in f.path.split("/"))
    }
    if store.get_file_info(path).is_file:
        with store.open_input_file(path) as source:
            previous = json.load(source)
        for name, stamp in previous.items():
            if current.get(name) != stamp:
                raise RuntimeError(f"Object bronze đã đổi hoặc mất: {name}")
    with store.open_output_stream(path) as dest:
        dest.write(json.dumps(current).encode())


def prune(building: bool = True):
    """Xoá index batch cũ. `building=False` (cuối DAG batch): bản dựng dở cũng là rác."""
    from serving.handoff import UNIFIED
    from taxi.jobs.b4_publish import VIEWS, alias_targets, creation_dates

    es = esu.client()
    for spec in VIEWS.values():
        targets = alias_targets(es, spec.alias)
        if len(targets) != 1:
            continue
        dates = creation_dates(es, f"{spec.alias}-r*")
        # Giữ bản đang phục vụ, bản trước đó (rollback) và các bản đang dựng.
        older = sorted(
            (i for i in dates if dates[i] < dates[targets[0]]), key=dates.get, reverse=True
        )
        stale = older[1:]
        if not building:
            stale += [i for i in dates if dates[i] > dates[targets[0]]]
        for index in stale:
            if not es.indices.get_alias(index=index)[index]["aliases"]:
                es.indices.delete(index=index)
    for alias, (_, realtime) in UNIFIED.items():
        if not es.exists(index="lambda-state", id=alias):
            continue
        state = es.get(index="lambda-state", id=alias)["_source"]
        before = datetime.fromisoformat(state["batch_cutoff"]) - timedelta(days=7)
        es.delete_by_query(
            index=realtime,
            conflicts="proceed",
            query={"range": {"window_start": {"lt": before.isoformat()}}},
        )
    # Chuyến realtime trước cutoff đã có ở batch, chỉ giữ thêm 7 ngày.
    if es.exists(index="lambda-state", id="zone-demand") and es.indices.exists(index=TRIPS):
        state = es.get(index="lambda-state", id="zone-demand")["_source"]
        before = datetime.fromisoformat(state["batch_cutoff"]) - timedelta(days=7)
        es.delete_by_query(
            index=TRIPS,
            conflicts="proceed",
            query={"range": {"pickup_datetime": {"lt": before.isoformat()}}},
        )
