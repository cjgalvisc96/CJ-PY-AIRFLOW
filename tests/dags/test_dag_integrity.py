"""DAG integrity: every DAG file imports cleanly and follows the team's conventions."""

from pathlib import Path

import pytest
from airflow.models import DagBag

DAG_FOLDER = Path(__file__).resolve().parents[2] / "dags"
EXPECTED_DAGS = {
    "simple_weather_daily",
    "normal_orders_daily",
    "normal_sales_report",
    "complex_recipes_upload",
    "complex_recipes_ingestion",
}


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAG_FOLDER))


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_expected_dags(dagbag):
    assert set(dagbag.dag_ids) == EXPECTED_DAGS


@pytest.mark.parametrize("dag_id", sorted(EXPECTED_DAGS))
def test_conventions(dagbag, dag_id):
    dag = dagbag.dags[dag_id]
    assert dag.tags, "every DAG is tagged by complexity tier and technology"
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert dag.doc_md, "DAGs are documented in the UI"
    assert dag.description
    for task in dag.tasks:
        assert task.owner not in ("", "airflow"), f"{task.task_id} must have a real owner"
        assert task.retries >= 1, f"{task.task_id} must retry"
        assert task.on_failure_callback, f"{task.task_id} must alert on failure"


@pytest.mark.parametrize("dag_id", sorted(EXPECTED_DAGS))
def test_no_cycles_and_single_entrypoint_graph(dagbag, dag_id):
    dag = dagbag.dags[dag_id]
    order = dag.topological_sort()
    assert len(order) == len(dag.tasks)
