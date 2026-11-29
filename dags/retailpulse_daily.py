"""Daily orchestration for the RetailPulse batch lakehouse."""

from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

SOURCE_ROOT = Path("/opt/airflow/src")
if str(SOURCE_ROOT) not in sys.path:
    sys.path.insert(0, str(SOURCE_ROOT))

from retailpulse.generate import generate_snapshot  # noqa: E402
from retailpulse.pipeline import run_pipeline  # noqa: E402

DATA_ROOT = Path(os.getenv("RETAILPULSE_DATA_ROOT", "/opt/airflow/data"))
SQL_ROOT = Path(os.getenv("RETAILPULSE_SQL_ROOT", "/opt/airflow/sql"))


def _generate_source_batch(**context: object) -> None:
    business_date = str(context["ds"])
    output_dir = generate_snapshot(DATA_ROOT / "raw", business_date)
    print(f"Generated source batch: {output_dir}")


def _run_lakehouse_pipeline() -> None:
    metrics = run_pipeline(DATA_ROOT / "raw", DATA_ROOT / "lake", SQL_ROOT)
    print(f"Pipeline metrics: {metrics}")


with DAG(
    dag_id="retailpulse_daily",
    description="Generate and process a deterministic retail source batch",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["retail", "pyspark", "lakehouse"],
) as dag:
    generate_source_batch = PythonOperator(
        task_id="generate_source_batch",
        python_callable=_generate_source_batch,
    )
    build_lakehouse = PythonOperator(
        task_id="build_lakehouse",
        python_callable=_run_lakehouse_pipeline,
    )

    generate_source_batch >> build_lakehouse
