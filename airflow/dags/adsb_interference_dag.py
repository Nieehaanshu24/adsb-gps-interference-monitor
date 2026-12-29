"""Airflow DAG for daily ADS-B GPS interference detection pipeline."""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

logger = logging.getLogger("adsb_dag")


def on_task_failure(context: dict) -> None:
    """Log structured failure alert details (extendable to Slack/email webhook)."""
    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else "unknown"
    task_id = ti.task_id if ti else "unknown"
    exec_date = context.get("ds", "unknown")
    exc = context.get("exception", "unknown")
    logger.error(
        "ALERT | DAG=%s | Task=%s | Date=%s | Error=%s",
        dag_id,
        task_id,
        exec_date,
        exc,
    )


default_args = {
    "owner": "data-eng",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": on_task_failure,
}

with DAG(
    dag_id="adsb_gps_interference_daily",
    description="Daily stream ingest -> quality gate -> dbt-duckdb -> event clustering -> retention",
    default_args=default_args,
    start_date=datetime(2026, 12, 28),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["adsb", "duckdb", "dbt"],
) as dag:
    stream_ingest = BashOperator(
        task_id="stream_ingest",
        bash_command="cd /opt/airflow && python -m src.stream_ingest --date {{ ds }}",
    )

    quality_gate = BashOperator(
        task_id="quality_gate",
        bash_command="cd /opt/airflow && python -m src.quality_gate --date {{ ds }}",
    )

    dbt_run_and_test = BashOperator(
        task_id="dbt_run_and_test",
        bash_command=(
            "cd /opt/airflow && "
            "dbt run --project-dir dbt_project --profiles-dir dbt_project && "
            "dbt test --project-dir dbt_project --profiles-dir dbt_project"
        ),
    )

    event_tracker = BashOperator(
        task_id="event_tracker",
        bash_command="cd /opt/airflow && python -m src.event_tracker",
    )

    retention_cleanup = BashOperator(
        task_id="retention_cleanup",
        bash_command="cd /opt/airflow && python -m src.retention",
    )

    stream_ingest >> quality_gate >> dbt_run_and_test >> event_tracker >> retention_cleanup
