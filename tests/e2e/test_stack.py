"""End-to-end: real DAG runs against a running deployment.

Targets docker compose by default (``http://localhost:8080``); point ``AIRFLOW_E2E_URL`` at Whirl
(``http://localhost:5000``) or a Kubernetes port-forward to reuse the same checks.

The orders pipeline needs the partner drop for the run's partition (yesterday, UTC). Seed it
first and opt in with ``AIRFLOW_E2E_SEEDED=1``::

    docker compose exec airflow-worker \
        airflow-pipelines seed-orders --ds $(date -u -d yesterday +%F)
"""

from __future__ import annotations

import os
import time

import pytest

from tests.support.airflow_api import AirflowApi

pytestmark = pytest.mark.e2e


@pytest.fixture(scope="module")
def api() -> AirflowApi:
    client = AirflowApi(
        os.environ.get("AIRFLOW_E2E_URL", "http://localhost:8080"),
        username=os.environ.get("AIRFLOW_E2E_USER", "airflow"),
        password=os.environ.get("AIRFLOW_E2E_PASSWORD", "airflow"),
    )
    client.wait_until_healthy()
    client.login()
    return client


def _assert_success(api: AirflowApi, dag_id: str, run_id: str, state: str) -> dict[str, str]:
    tasks = api.task_states(dag_id, run_id)
    assert state == "success", f"{dag_id} {run_id} ended {state}: {tasks}"
    return tasks


def _wait_for_new_run(
    api: AirflowApi, dag_id: str, after: str | None, timeout: float = 180
) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        run = api.latest_run(dag_id)
        if run and run["dag_run_id"] != after:
            return run
        time.sleep(5)
    raise TimeoutError(f"No new run of {dag_id} within {timeout}s")


def test_no_import_errors(api):
    assert api.import_errors() == []


def test_simple_weather(api):
    run_id, state = api.run_dag("simple_weather_daily")
    tasks = _assert_success(api, "simple_weather_daily", run_id, state)
    assert set(tasks) == {"create_table", "extract", "transform", "load"}


def test_complex_rag_upload_triggers_ingestion_via_asset(api):
    api.wait_for_dag("complex_recipes_ingestion")
    api.unpause("complex_recipes_ingestion")
    previous = api.latest_run("complex_recipes_ingestion")

    run_id, state = api.run_dag("complex_recipes_upload")
    _assert_success(api, "complex_recipes_upload", run_id, state)

    run = _wait_for_new_run(api, "complex_recipes_ingestion", previous and previous["dag_run_id"])
    assert run["run_type"] == "asset_triggered"
    final = api.wait_for_run("complex_recipes_ingestion", run["dag_run_id"])
    tasks = _assert_success(api, "complex_recipes_ingestion", run["dag_run_id"], final)
    assert tasks["validate"] == "success"


@pytest.mark.skipif(os.environ.get("AIRFLOW_E2E_SEEDED") != "1", reason="partner drop not seeded")
def test_normal_orders_and_asset_triggered_report(api):
    api.wait_for_dag("normal_sales_report")
    api.unpause("normal_sales_report")
    previous = api.latest_run("normal_sales_report")

    run_id, state = api.run_dag("normal_orders_daily")
    tasks = _assert_success(api, "normal_orders_daily", run_id, state)
    assert tasks["quarantine_batch"] == "skipped"
    assert tasks["quality_checks.table_checks"] == "success"

    report = _wait_for_new_run(api, "normal_sales_report", previous and previous["dag_run_id"])
    final = api.wait_for_run("normal_sales_report", report["dag_run_id"])
    _assert_success(api, "normal_sales_report", report["dag_run_id"], final)
