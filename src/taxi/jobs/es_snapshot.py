"""Snapshot Elasticsearch lên Silo (repository S3) và khôi phục.

    python -m taxi.jobs.es_snapshot setup [--readonly]  # repo + SLM hằng đêm
    python -m taxi.jobs.es_snapshot analyze             # Silo có đủ tương thích S3
    python -m taxi.jobs.es_snapshot take                # chụp ngay theo policy
    python -m taxi.jobs.es_snapshot list
    python -m taxi.jobs.es_snapshot restore --test      # sang restored-*, so doc, xoá
    python -m taxi.jobs.es_snapshot restore             # cụm mới: index + Kibana + global

Khoá Silo nằm trong keystore ES (deploy.sh), endpoint/region là cấu hình node (compose).
"""

from __future__ import annotations

import argparse
import time

from elasticsearch import Elasticsearch, NotFoundError

from project_config import DEFAULT_MINIO_BUCKET
from taxi import es as esu

REPO = "silo"
POLICY = "nightly"
BASE_PATH = "es-snapshots"
# Chỉ index của dự án: bỏ index/data stream nội bộ (tên ".", ilm-history) vì cụm mới tự tạo,
# restore sẽ trùng tên; bỏ log dịch vụ (ILM 3 ngày). SLM config không có expand_wildcards.
INDICES = ["*", "-.*", "-ilm-history-*", "-svc-logs-*"]
# saved objects Kibana nằm trong system index, chỉ lấy được qua feature state
FEATURES = ["kibana"]
# 19:00 UTC = 02:00 giờ VN; giữ 7 ngày, tối thiểu 2 bản
SCHEDULE = "0 0 19 * * ?"
RETENTION = {"expire_after": "7d", "min_count": 2, "max_count": 7}
# test mặc định bỏ 2 view lớn nhất (~4,5 GB mỗi thế hệ) cho nhẹ đĩa
TEST_INDICES = [*INDICES, "-batch-od_daily-*", "-batch-zone_hourly_demand-*"]
TEST_PREFIX = "restored-"


def setup(es: Elasticsearch, readonly: bool = False) -> None:
    # PUT repo kèm verify: mọi node phải đọc/ghi được bucket
    es.snapshot.create_repository(
        name=REPO,
        repository={
            "type": "s3",
            "settings": {
                "bucket": DEFAULT_MINIO_BUCKET,
                "base_path": BASE_PATH,
                "client": "default",
                "readonly": readonly,
            },
        },
    )
    print(f"repo {REPO}: s3://{DEFAULT_MINIO_BUCKET}/{BASE_PATH} (readonly={readonly})")
    if readonly:
        return
    es.slm.put_lifecycle(
        policy_id=POLICY,
        schedule=SCHEDULE,
        name="<nightly-{now/d}>",
        repository=REPO,
        config={"indices": INDICES, "include_global_state": True, "feature_states": FEATURES},
        retention=RETENTION,
    )
    print(f"SLM {POLICY}: {SCHEDULE} (UTC), giữ {RETENTION}")


def analyze(es: Elasticsearch) -> None:
    # bản nhỏ của repository analysis; lỗi nghĩa là Silo không đủ tương thích S3
    result = es.snapshot.repository_analyze(
        name=REPO, blob_count=20, max_blob_size="2mb", max_total_data_size="20mb", timeout="300s"
    )
    summary = result["summary"]
    print(
        f"analyze OK: {result['blob_count']} blob, ghi {summary['write']['count']} lần,"
        f" đọc {summary['read']['count']} lần, {result['listing_elapsed']} liệt kê"
    )


def snapshots(es: Elasticsearch) -> list[dict]:
    return es.snapshot.get(repository=REPO, snapshot="*", sort="start_time")["snapshots"]


def latest(items: list[dict]) -> str:
    done = [s for s in items if s["state"] == "SUCCESS"]
    if not done:
        raise SystemExit("Chưa có snapshot SUCCESS")
    return max(done, key=lambda s: s["start_time_in_millis"])["snapshot"]


def wait(es: Elasticsearch, name: str, start_timeout: int = 60) -> dict:
    # SLM execute trả tên ngay, snapshot hiện trong repo sau đó một nhịp
    deadline = time.monotonic() + start_timeout
    while True:
        try:
            snap = es.snapshot.get(repository=REPO, snapshot=name)["snapshots"][0]
        except NotFoundError:
            if time.monotonic() > deadline:
                raise
            snap = {"state": "IN_PROGRESS"}
        if snap["state"] != "IN_PROGRESS":
            return snap
        time.sleep(5)


def take(es: Elasticsearch) -> None:
    name = es.slm.execute_lifecycle(policy_id=POLICY)["snapshot_name"]
    print(f"đang chụp {name}")
    snap = wait(es, name)
    status = es.snapshot.status(repository=REPO, snapshot=name)["snapshots"][0]["stats"]
    print(
        f"{name}: {snap['state']}, {len(snap['indices'])} index,"
        f" {status['total']['size_in_bytes'] / 2**30:.2f} GB tổng,"
        f" mới chép {status['incremental']['size_in_bytes'] / 2**30:.2f} GB,"
        f" {snap['duration_in_millis'] / 1000:.0f}s"
    )
    if snap["state"] != "SUCCESS":
        raise SystemExit(f"Snapshot {snap['state']}: {snap.get('failures')}")


def counts(es: Elasticsearch, pattern: str) -> dict[str, int]:
    rows = es.cat.indices(index=pattern, h="index,docs.count", format="json")
    return {r["index"]: int(r["docs.count"]) for r in rows}


def restore_test(es: Elasticsearch, name: str, indices: list[str]) -> None:
    # không lấy alias: alias khôi phục sẽ trỏ thêm vào restored-* làm lệch dữ liệu đang phục vụ
    es.snapshot.restore(
        repository=REPO,
        snapshot=name,
        indices=indices,
        include_aliases=False,
        include_global_state=False,
        rename_pattern="(.+)",
        rename_replacement=TEST_PREFIX + "$1",
        index_settings={"index.number_of_replicas": 0},
        wait_for_completion=True,
    )
    restored = counts(es, TEST_PREFIX + "*")
    try:
        live = counts(es, ",".join(i.removeprefix(TEST_PREFIX) for i in restored))
        bad = {
            i: (n, live.get(i.removeprefix(TEST_PREFIX)))
            for i, n in restored.items()
            if n != live.get(i.removeprefix(TEST_PREFIX))
        }
        print(f"khôi phục thử {len(restored)} index, {sum(restored.values()):,} doc từ {name}")
        # index realtime vẫn đang nhận dữ liệu nên có thể lệch so với lúc chụp
        for index, (got, now) in sorted(bad.items()):
            print(f"  lệch {index}: snapshot {got:,} / hiện tại {now}")
    finally:
        # ES chặn xoá bằng wildcard (action.destructive_requires_name), xoá theo tên
        if restored:
            es.indices.delete(index=",".join(restored))


def restore_full(es: Elasticsearch, name: str) -> None:
    # cụm mới: index + alias + template/ILM/SLM (global state) + saved objects Kibana
    es.snapshot.restore(
        repository=REPO,
        snapshot=name,
        indices=INDICES,
        include_global_state=True,
        feature_states=FEATURES,
        wait_for_completion=True,
    )
    print(f"đã khôi phục {name}")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("action", choices=["setup", "analyze", "take", "list", "restore"])
    parser.add_argument("--readonly", action="store_true", help="cụm khác đang ghi repo")
    parser.add_argument("--snapshot", help="mặc định: bản SUCCESS mới nhất")
    parser.add_argument("--test", action="store_true", help="khôi phục sang restored-* rồi xoá")
    parser.add_argument("--indices", default=",".join(TEST_INDICES), help="chỉ cho --test")
    args = parser.parse_args(argv)
    es = esu.client().options(request_timeout=3600)
    if args.action == "setup":
        setup(es, args.readonly)
    elif args.action == "analyze":
        analyze(es)
    elif args.action == "take":
        take(es)
    elif args.action == "list":
        for snap in snapshots(es):
            print(snap["snapshot"], snap["state"], snap["start_time"], len(snap["indices"]))
    else:
        name = args.snapshot or latest(snapshots(es))
        if args.test:
            restore_test(es, name, args.indices.split(","))
        else:
            restore_full(es, name)


if __name__ == "__main__":
    main()
