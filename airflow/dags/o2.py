"""Điều phối batch và ML theo giờ ảo."""

from datetime import UTC, datetime, timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.standard.operators.python import PythonOperator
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


def spark_task(task_id, job):
    return SparkSubmitOperator(
        task_id=task_id,
        conn_id="spark_default",
        application=APP,
        application_args=[job, RUN, CUTOFF],
        packages=DEFAULT_SPARK_PACKAGES,
        driver_memory=DEFAULT_SPARK_DRIVER_MEMORY,
        conf={"spark.jars.ivy": DEFAULT_SPARK_IVY_DIR},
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
    )

with DAG("ml_forecast", schedule=DAY / 24, **OPTIONS) as ml_forecast:
    hour = task("issue_hour", runtime.forecast_hour)
    hour >> task("forecast_and_dispatch", runtime.forecast, hour.output)

with DAG("ml_retrain", schedule=None, **OPTIONS) as ml_retrain:
    task("train_and_promote", runtime.retrain)

with DAG("maintenance", schedule=DAY, **OPTIONS) as maintenance:
    task("audit_bronze", upkeep.check_bronze) >> task("prune_views", upkeep.prune)
