from __future__ import annotations

import subprocess
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

CONFIG_PATH = Path("/app/config.docker.toml")


def run_cli(command: str, arguments: list[str] | None = None) -> None:
    """Run one existing hm_pipeline CLI command and fail the Airflow task on errors."""
    subprocess.run(
        [
            sys.executable,
            "-m",
            "hm_pipeline.cli",
            "--config",
            str(CONFIG_PATH),
            command,
            *(arguments or []),
        ],
        check=True,
    )


def replay_transactions(**context: Any) -> None:
    """Use trigger dates when supplied, otherwise use dates from the TOML config."""
    from hm_pipeline.config.settings import Settings

    settings = Settings.load(CONFIG_PATH)
    params = context["params"]
    start_date = params.get("start_date") or settings.replay_start_date
    end_date = params.get("end_date") or settings.replay_end_date
    if not start_date or not end_date:
        raise AirflowException(
            "Set replay start_date and end_date in the config, or enter both when "
            "triggering this DAG."
        )

    try:
        start = date.fromisoformat(str(start_date))
        end = date.fromisoformat(str(end_date))
    except ValueError as exc:
        raise AirflowException("Replay dates must use YYYY-MM-DD format.") from exc
    if start > end:
        raise AirflowException("Replay start_date must be on or before end_date.")

    run_cli(
        "replay-transactions",
        ["--start-date", start.isoformat(), "--end-date", end.isoformat()],
    )


with DAG(
    dag_id="hm_end_to_end_pipeline",
    description="Validate H&M source data, publish transactions to Kafka, and archive them as Parquet.",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "start_date": Param(
            None,
            type=["null", "string"],
            format="date",
            description="Inclusive replay date (YYYY-MM-DD); can be set in the mounted TOML config instead.",
        ),
        "end_date": Param(
            None,
            type=["null", "string"],
            format="date",
            description="Inclusive replay date (YYYY-MM-DD); can be set in the mounted TOML config instead.",
        ),
    },
    tags=["hm", "pipeline"],
) as dag:
    ingest_customers = PythonOperator(
        task_id="ingest_customers",
        python_callable=run_cli,
        op_kwargs={"command": "ingest-customers"},
    )
    ingest_articles = PythonOperator(
        task_id="ingest_articles",
        python_callable=run_cli,
        op_kwargs={"command": "ingest-articles"},
    )
    validate_transactions = PythonOperator(
        task_id="validate_transactions",
        python_callable=run_cli,
        op_kwargs={"command": "validate-transactions"},
    )
    archive_transactions_source = PythonOperator(
        task_id="archive_transactions_source",
        python_callable=run_cli,
        op_kwargs={"command": "upload-raw-transactions"},
    )
    publish_transactions = PythonOperator(
        task_id="publish_transactions_to_kafka",
        python_callable=replay_transactions,
    )
    consume_transactions = PythonOperator(
        task_id="consume_kafka_to_raw_parquet",
        python_callable=run_cli,
        op_kwargs={
            "command": "consume-kafka-raw",
            "arguments": [
                "--output-dir",
                "/lake-data/raw/transactions",
                "--checkpoint-dir",
                "/checkpoints/spark-kafka-raw",
            ],
        },
    )

    ingest_customers >> ingest_articles >> validate_transactions
    validate_transactions >> archive_transactions_source >> publish_transactions
    publish_transactions >> consume_transactions
