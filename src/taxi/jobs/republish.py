"""Đẩy lại bảng phân tích đã có trong gold lên Elasticsearch, không tính lại.

Dùng khi ES mới dựng (cụm mới, ES mất dữ liệu): gold trên Silo vẫn là nguồn gốc.
Index đã có thì bỏ qua, `--force` để ghi lại.
Chạy: `python -m taxi.jobs.republish [--force]`.
"""

from __future__ import annotations

import argparse

import pyarrow.dataset as ds
from elasticsearch import helpers

from taxi.eda.summarize import PUBLISHED
from taxi.es import client
from taxi.jobs.analytics_io import dataset, publish
from taxi.storage import GOLD, key, object_store

# alias ES -> {tên view: bảng trong gold}, khớp với các job A1, A5, A7, A9 và E2-E5
GROUPS = {
    "analytics-trend": {
        n: n
        for n in ("a1_monthly", "a1_yearly", "a1_seasonality", "a1_zones", "a1_area", "a1_vendor")
    },
    "events": {"a5_anomalies": "a5_anomalies"},
    "analytics-policy": {n: n for n in ("a7_policy_weekly", "a7_policy_did")},
    "analytics-earnings": {"a9_earnings_ci": "a9_earnings_ci"},
    "eda": {n: f"eda/{n}" for n in PUBLISHED},
}
PROFILE_INDEX = "eda-column-profile"


def column_profile(es) -> int:
    # bảng E1 do Spark ghi theo partition period=YYYY-MM, id giống taxi.eda.profile
    source = ds.dataset(
        key(GOLD, "eda", "column_profile"),
        filesystem=object_store(),
        format="parquet",
        partitioning="hive",
    )
    rows = source.to_table().to_pylist()
    helpers.bulk(
        es,
        (
            {
                "_index": PROFILE_INDEX,
                "_id": f"{r.pop('period')}:{r['column']}",
                "_source": r,
            }
            for r in rows
        ),
    )
    return len(rows)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--force", action="store_true", help="ghi lại kể cả khi index đã có")
    args = parser.parse_args()
    es = client()
    for alias, views in GROUPS.items():
        if not args.force and es.indices.exists_alias(name=alias):
            print(alias, "đã có, bỏ qua")
            continue
        frames = {
            name: dataset(f"{GOLD}/{path}").to_table().to_pandas() for name, path in views.items()
        }
        publish(alias, frames)
        print(alias, {name: len(frame) for name, frame in frames.items()})
    if args.force or not es.indices.exists(index=PROFILE_INDEX):
        print(PROFILE_INDEX, column_profile(es))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
