"""Test-wide configuration.

Airflow reads its configuration at import time, so the environment is prepared here, before
any test module imports Airflow. Every xdist worker gets its own throwaway AIRFLOW_HOME.
"""

from __future__ import annotations

import os
import tempfile

os.environ["AIRFLOW_HOME"] = tempfile.mkdtemp(prefix="airflow-home-")
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
os.environ["AIRFLOW__CORE__UNIT_TEST_MODE"] = "True"
os.environ.pop("OTEL_EXPORTER_OTLP_ENDPOINT", None)  # telemetry is a no-op unless a test opts in

import pytest

from airflow_pipelines.common import observability
from tests.support.fakes import FakeS3Hook


@pytest.fixture(autouse=True)
def _isolated_telemetry(monkeypatch):
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_ENDPOINT", raising=False)
    observability._reset_for_tests()
    yield
    observability._reset_for_tests()


@pytest.fixture
def fake_s3(monkeypatch) -> FakeS3Hook:
    """One in-memory S3 shared by every pipeline module that talks to S3."""
    from airflow_pipelines.orders import pipeline as orders_pipeline
    from airflow_pipelines.recipes import pipeline as recipes_pipeline

    hook = FakeS3Hook()
    monkeypatch.setattr(orders_pipeline, "_s3", lambda conn_id: hook)
    monkeypatch.setattr(recipes_pipeline, "_s3", lambda conn_id: hook)
    return hook
