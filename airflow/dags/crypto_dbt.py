"""Hourly batch side of the pipeline: check that data is flowing, then rebuild silver and gold."""

import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

DBT_BIN = os.environ.get("DBT_BIN", "/home/airflow/dbt-venv/bin/dbt")
DBT_PROJECT_DIR = os.environ.get("DBT_PROJECT_DIR", "/opt/dbt")

# The dbt project is mounted read-only; dbt's build artifacts and logs go to /tmp.
DBT_ARGS = (
    f"--project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR} "
    "--target-path /tmp/dbt-target --log-path /tmp/dbt-logs"
)


@dag(
    dag_id="crypto_dbt",
    description="Source freshness check, then dbt build (silver and gold models + tests)",
    schedule="5 * * * *",  # every hour at :05
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["crypto", "dbt"],
    doc_md=__doc__,
)
def crypto_dbt() -> None:
    # Fails when bronze.prices has had no new row for 30 minutes: the streaming side is down.
    source_freshness = BashOperator(
        task_id="source_freshness",
        bash_command=f"{DBT_BIN} source freshness {DBT_ARGS}",
    )
    # Models and data tests. Runs only if fresh data arrived.
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"{DBT_BIN} build {DBT_ARGS}",
    )
    source_freshness >> dbt_build


crypto_dbt()
