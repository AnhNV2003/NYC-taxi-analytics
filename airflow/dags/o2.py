"""Điều phối batch và ML theo giờ ảo."""

import os
import sys
from datetime import UTC, datetime, timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.standard.operators.python import PythonOperator, ShortCircuitOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG

from project_config import (
    DEFAULT_SPARK_DRIVER_MEMORY,
    DEFAULT_SPARK_IVY_DIR,
    DEFAULT_SPARK_PACKAGES,
    PROJECT_ROOT,
    SIM_SPEEDUP,
)
from taxi.orchestration import maintenance as upkeep
from taxi.orchestration import runtime

APP = str(PROJECT_ROOT / "src/taxi/orchestration/batch.py")
RUN = "{{ run_id }}"
CUTOFF = "{{ ti.xcom_pull(task_ids='compute_cutoff') }}"
OPTIONS = {
    "start_date": datetime(2023, 1, 1, tzinfo=UTC),
    "catchup": False,
    "is_paused_upon_creation": True,
    "max_active_runs": 1,
    "default_args": {"retries": 2, "retry_delay": timedelta(seconds=30)},
}
DAY = timedelta(days=1) / SIM_SPEEDUP
BATCH_MASTER = os.getenv("BATCH_SPARK_MASTER")
BATCH_JOBS = {job.strip() for job in os.getenv("BATCH_SPARK_JOBS", "silver").split(",")}
if BATCH_MASTER and BATCH_JOBS - {"silver", "gates", "gold", "publish"}:
    raise ValueError("BATCH_SPARK_JOBS chỉ nhận tập con của silver, gates, gold, publish")


def spark_task(task_id, job):
    options = {
        "conn_id": "spark_default",
        "packages": DEFAULT_SPARK_PACKAGES,
        "conf": {"spark.jars.ivy": DEFAULT_SPARK_IVY_DIR},
    }
    if BATCH_MASTER and job in BATCH_JOBS:
        host = os.environ["BATCH_SPARK_DRIVER_HOST"]
        cores = os.getenv("BATCH_SPARK_EXECUTOR_CORES", "2")
        if job == "publish":
            # nạp ES ít tốn RAM: thêm core = thêm luồng bulk (Elastic: 1 luồng khó dùng hết sức ghi)
            cores = os.getenv("BATCH_SPARK_PUBLISH_CORES") or cores
        env = {
            "SPARK_MASTER": BATCH_MASTER,
            "SPARK_DRIVER_HOST": host,
            "SPARK_DRIVER_BIND_ADDRESS": host,
            "SPARK_PACKAGES": "",
            "PYSPARK_DRIVER_PYTHON": sys.executable,
            "PYSPARK_PYTHON": "/usr/local/bin/python",
            "ZONE_LOOKUP_PATH": os.environ["BATCH_SPARK_ZONE_LOOKUP"],
            "SIM_STORE_URI": os.environ["BATCH_SPARK_SIM_STORE"],
        }
        options = {
            "conn_id": "spark_batch",
            "deploy_mode": "client",
            "executor_memory": os.getenv("BATCH_SPARK_EXECUTOR_MEMORY", "2g"),
            # 1 core/executor: bớt tiến trình Python, vừa trần RAM container worker
            "executor_cores": int(cores),
            "properties_file": "/run/taxi-spark/spark-defaults.conf",
            # off-heap JVM; bỏ pyspark.memory: PySpark áp RLIMIT_AS (bộ nhớ ảo), gây MemoryError
            "conf": {
                "spark.executor.memoryOverhead": os.getenv("BATCH_SPARK_EXECUTOR_OVERHEAD", "512m"),
            },
            "env_vars": env,
        }
    return SparkSubmitOperator(
        task_id=task_id,
        application=APP,
        application_args=[job, RUN, CUTOFF],
        driver_memory=DEFAULT_SPARK_DRIVER_MEMORY,
        **options,
    )


def task(name, fn, *args):
    return PythonOperator(task_id=name, python_callable=fn, op_args=list(args))


with DAG(
    "lambda_recompute",
    schedule=DAY,
    **{
        **OPTIONS,
        "default_args": {
            **OPTIONS["default_args"],
            "on_success_callback": runtime.record_task,
            "on_failure_callback": runtime.record_task,
        },
    },
) as lambda_recompute:
    (
        task("compute_cutoff", runtime.compute_cutoff, RUN, "{{ dag_run.conf.get('cutoff', '') }}")
        >> spark_task("b1_bronze_to_silver", "silver")
        >> spark_task("dc6_dq_gates", "gates")
        >> spark_task("b3_batch_views", "gold")
        >> spark_task("o3_swap_views", "publish")
        >> task("o4_handoff", runtime.handoff, RUN, CUTOFF)
        >> task(
            "o6_evaluate_model",
            runtime.evaluate,
            RUN,
            CUTOFF,
            "{{ dag_run.conf.get('evaluate_model', false) }}",
        )
        # mỗi lần chạy tạo bộ index mới: dọn ngay để không đầy đĩa ES
        >> task("prune_views", upkeep.prune, False)
    )

with DAG("ml_forecast", schedule=DAY / 24, **OPTIONS) as ml_forecast:
    hour = task("issue_hour", runtime.forecast_hour)
    run = task("forecast_and_dispatch", runtime.forecast, hour.output)
    # O6: WAPE trượt 24h vượt ngưỡng -> tự train lại (model mới chỉ dùng nếu tốt hơn)
    gate = ShortCircuitOperator(
        task_id="o6_drift_gate", python_callable=lambda flag: bool(flag), op_args=[run.output]
    )
    (
        hour
        >> run
        >> gate
        >> TriggerDagRunOperator(task_id="o6_trigger_retrain", trigger_dag_id="ml_retrain")
    )

with DAG("ml_retrain", schedule=None, **OPTIONS) as ml_retrain:
    task("train_and_promote", runtime.retrain)

with DAG("maintenance", schedule=DAY, **OPTIONS) as maintenance:
    task("audit_bronze", upkeep.check_bronze) >> task("prune_views", upkeep.prune)
