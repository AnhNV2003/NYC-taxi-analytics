"""Điểm vào spark-submit cho B1, DC6, B3 và B4/O3."""

import argparse
import hashlib
from datetime import datetime

from serving.handoff import UNIFIED, alias_actions
from spark_session import build_spark_session
from taxi import es as esu
from taxi.jobs import b1_silver as b1
from taxi.jobs import b3_gold as b3
from taxi.jobs import b4_publish as b4
from taxi.jobs import dc6_gates, dq_gates
from taxi.jobs.bronze_to_silver import run as run_b1
from taxi.storage import GOLD, s3a


def silver(spark, run_id, cutoff):
    totals = run_b1(spark, run_id, cutoff)
    esu.client().update(index="batch-runs", id=run_id, doc={"rows": totals}, retry_on_conflict=5)


def gates(spark, run_id, cutoff):
    dq_gates.run(spark, run_id, cutoff, esu.client())
    dc6_gates.run(spark, run_id, cutoff)


def gold(spark, run_id, cutoff):
    checks = spark.read.parquet(dq_gates.report_path(run_id))
    b3.run(spark, run_id, b3.parse_cutoff(cutoff), b3.DEFAULT_WEEKS, checks=checks)


def publish(spark, run_id, cutoff):
    manifest = b3.read_gold_manifest()
    if manifest["run_id"] != run_id or datetime.fromisoformat(
        manifest["batch_cutoff"]
    ) != datetime.fromisoformat(cutoff):
        raise RuntimeError("Manifest gold khác lần chạy hiện tại")
    es = esu.client()
    actions, targets = [], {}
    # Không chạm alias trước khi đủ mọi view.
    suffix = hashlib.sha256(run_id.encode()).hexdigest()
    for spec in b4.VIEWS.values():
        index = b4.index_name(spec.name, suffix)
        current = b4.alias_targets(es, spec.alias)
        expected = manifest["rows"][spec.name]
        if index not in current:
            if es.indices.exists(index=index):
                if es.indices.get_alias(index=index)[index]["aliases"]:
                    raise RuntimeError(f"Index đang phục vụ: {index}")
                es.indices.delete(index=index)
            frame = spark.read.parquet(s3a(GOLD, spec.name))
            es.indices.create(
                index=index,
                mappings=b4.es_mapping(b4.es_schema(spec, frame)),
                settings={"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "-1"},
            )
            b4.to_es_frame(spec, frame).coalesce(4).foreachPartition(
                b4.bulk_partition(
                    b4.DEFAULT_ES_HOSTS, spec, index, b4.doc_meta(spec, run_id, cutoff)
                )
            )
            # nạp xong mới nhân bản: ghi nhanh hơn so với ghi song song vào replica
            es.indices.put_settings(
                index=index,
                settings={
                    "refresh_interval": "1s",
                    "number_of_replicas": b4.DEFAULT_ES_REPLICAS,
                },
            )
            es.indices.refresh(index=index)
        if es.count(index=index)["count"] != expected:
            raise RuntimeError(f"Số dòng không khớp: {index}")
        actions.extend(b4.alias_actions(spec.alias, index, current))
        targets[spec.alias] = index
    esu.ensure_templates(es)
    for alias, (batch_alias, realtime) in UNIFIED.items():
        if not es.indices.exists(index=realtime):
            es.indices.create(index=realtime)
        actions.extend(alias_actions(alias, targets[batch_alias], realtime, cutoff))
    es.indices.update_aliases(actions=actions)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    jobs = {"silver": silver, "gates": gates, "gold": gold, "publish": publish}
    parser.add_argument("job", choices=jobs)
    parser.add_argument("run_id")
    parser.add_argument("cutoff")
    args = parser.parse_args()
    spark = build_spark_session(f"o2-{args.job}", extra_configs=b1.SPARK_CONFIGS)
    try:
        jobs[args.job](spark, args.run_id, args.cutoff)
    finally:
        spark.stop()
