"""DAG integrity tests: every DAG imports, and crypto_dbt has the expected shape."""

from pathlib import Path

import pytest

DagBag = pytest.importorskip("airflow.dag_processing.dagbag").DagBag

DAGS_FOLDER = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS_FOLDER))


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_crypto_dbt_shape(dagbag):
    dag = dagbag.dags["crypto_dbt"]
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert set(dag.task_ids) == {"source_freshness", "dbt_build"}
    assert dag.get_task("dbt_build").upstream_task_ids == {"source_freshness"}


def test_tasks_retry(dagbag):
    for task in dagbag.dags["crypto_dbt"].tasks:
        assert task.retries == 2
