"""O4: bàn giao batch/speed tại `batch_cutoff`.

Alias hợp nhất `zone-demand` = index batch (lọc `window_start < cutoff`) + index real-time (lọc
`window_start >= cutoff` và `grain = 1h`), đổi trong MỘT lệnh `_aliases` nên không lúc nào đếm
trùng/hụt. Sau đó ghi `lambda-state` và dọn real-time cũ hơn `cutoff - retention`.

Chạy: `python -m serving.handoff` (cutoff/run_id lấy từ `batch-runs` mới nhất).
"""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime, timedelta

from taxi import es as esu

UNIFIED = {
    # alias hợp nhất -> (alias batch, index real-time)
    "zone-demand": ("batch-zone_hourly_demand", "realtime-zone-demand"),
}
STATE_INDEX = "lambda-state"


def latest_run(es) -> dict:
    res = es.search(
        index="batch-runs",
        size=1,
        sort=[{"started_at": "desc"}],
        query={"term": {"status": "success"}},
    )
    hits = res["hits"]["hits"]
    if not hits:
        raise SystemExit("chưa có batch run nào trong batch-runs")
    return hits[0]["_source"]


def concrete_index(es, alias: str) -> str:
    return next(iter(es.indices.get_alias(name=alias)))


def alias_actions(unified: str, batch_index: str, realtime_index: str, cutoff: str) -> list[dict]:
    return [
        {"remove": {"index": "*", "alias": unified, "must_exist": False}},
        {
            "add": {
                "index": batch_index,
                "alias": unified,
                "filter": {"range": {"window_start": {"lt": cutoff}}},
            }
        },
        {
            "add": {
                "index": realtime_index,
                "alias": unified,
                # real-time có 3 độ mịn (5m, 1h, 1h_slide15m); alias chỉ lấy 1h như batch
                "filter": {
                    "bool": {
                        "filter": [
                            {"range": {"window_start": {"gte": cutoff}}},
                            {"term": {"grain": "1h"}},
                        ]
                    }
                },
            }
        },
    ]


def handoff(es, cutoff: str, run_id: str, retention_days: int) -> dict:
    esu.ensure_templates(es)
    actions, state = [], []
    for unified, (batch_alias, realtime_index) in UNIFIED.items():
        if not es.indices.exists(index=realtime_index):
            es.indices.create(index=realtime_index)
        batch_index = concrete_index(es, batch_alias)
        actions += alias_actions(unified, batch_index, realtime_index, cutoff)
        state.append(
            {
                "view": unified,
                "batch_cutoff": cutoff,
                "run_id": run_id,
                "batch_index": batch_index,
                "realtime_index": realtime_index,
                "kpi_index": concrete_index(es, "batch-daily_kpi"),
                "updated_at": datetime.now(UTC).isoformat(),
            }
        )
    es.indices.update_aliases(actions=actions)
    for doc in state:
        es.index(index=STATE_INDEX, id=doc["view"], document=doc, refresh=True)
    # giữ lại real-time trước cutoff một khoảng để so batch vs stream (N4)
    keep_from = datetime.fromisoformat(cutoff) - timedelta(days=retention_days)
    deleted = 0
    for _, realtime_index in UNIFIED.values():
        res = es.delete_by_query(
            index=realtime_index,
            query={"range": {"window_start": {"lt": keep_from.isoformat()}}},
            conflicts="proceed",
        )
        deleted += res.get("deleted", 0)
    return {"state": state, "realtime_deleted": deleted}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cutoff", help="ISO có offset; mặc định lấy từ batch-runs mới nhất")
    parser.add_argument("--run-id")
    parser.add_argument("--retention-days", type=int, default=7)
    args = parser.parse_args()
    es = esu.client()
    run = latest_run(es) if not (args.cutoff and args.run_id) else {}
    out = handoff(
        es,
        args.cutoff or run["batch_cutoff"],
        args.run_id or run["run_id"],
        args.retention_days,
    )
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
