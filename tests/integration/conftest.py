"""Real services in throwaway Docker containers (pytest-docker-tools), random host ports.

Connections are injected as ``AIRFLOW_CONN_*`` environment variables, exactly how the
docker compose stack and the Helm chart provide them, so the real hooks are exercised.
"""

from __future__ import annotations

import json
import time

import pytest
import requests
from pytest_docker_tools import container

postgres = container(
    image="postgres:16",
    scope="module",
    environment={"POSTGRES_USER": "test", "POSTGRES_PASSWORD": "test", "POSTGRES_DB": "warehouse"},
    ports={"5432/tcp": None},
)

s3 = container(
    image="rustfs/rustfs:1.0.7",
    scope="module",
    environment={
        "RUSTFS_ACCESS_KEY": "pipelines",
        "RUSTFS_SECRET_KEY": "pipelines123",
        "RUSTFS_VOLUMES": "/data",
    },
    ports={"9000/tcp": None},
)

weaviate = container(
    image="cr.weaviate.io/semitechnologies/weaviate:1.33.0",
    scope="module",
    command=["--host", "0.0.0.0", "--port", "8080", "--scheme", "http"],
    environment={
        "AUTHENTICATION_ANONYMOUS_ACCESS_ENABLED": "true",
        "DEFAULT_VECTORIZER_MODULE": "none",
        "PERSISTENCE_DATA_PATH": "/var/lib/weaviate",
        "CLUSTER_HOSTNAME": "node1",
    },
    ports={"8080/tcp": None, "50051/tcp": None},
)


def _wait(check, what: str, timeout: float = 90) -> None:
    deadline = time.monotonic() + timeout
    last: Exception | None = None
    while time.monotonic() < deadline:
        try:
            if check():
                return
        except Exception as exc:
            last = exc
        time.sleep(1)
    raise TimeoutError(f"{what} not ready after {timeout}s: {last}")


@pytest.fixture(scope="module")
def warehouse_conn(postgres) -> str:
    import psycopg2

    port = postgres.ports["5432/tcp"][0]
    uri = f"postgres://test:test@127.0.0.1:{port}/warehouse"

    def ready():
        psycopg2.connect(
            host="127.0.0.1", port=port, user="test", password="test", dbname="warehouse"
        ).close()
        return True

    _wait(ready, "postgres")
    return uri


@pytest.fixture(scope="module")
def s3_conn(s3) -> str:
    import boto3

    endpoint = f"http://127.0.0.1:{s3.ports['9000/tcp'][0]}"
    client = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id="pipelines",
        aws_secret_access_key="pipelines123",
        region_name="us-east-1",
    )
    _wait(lambda: client.list_buckets() is not None, "s3")
    for bucket in ("landing", "lake", "recipes"):
        client.create_bucket(Bucket=bucket)
    return json.dumps(
        {
            "conn_type": "aws",
            "login": "pipelines",
            "password": "pipelines123",
            "extra": {"endpoint_url": endpoint, "region_name": "us-east-1"},
        }
    )


@pytest.fixture(scope="module")
def weaviate_conn(weaviate) -> str:
    http_port = weaviate.ports["8080/tcp"][0]
    grpc_port = weaviate.ports["50051/tcp"][0]
    _wait(
        lambda: requests.get(f"http://127.0.0.1:{http_port}/v1/.well-known/ready", timeout=2).ok,
        "weaviate",
    )
    return json.dumps(
        {
            "conn_type": "generic",
            "host": "127.0.0.1",
            "port": int(http_port),
            "extra": {"grpc_port": int(grpc_port)},
        }
    )


@pytest.fixture
def connections(monkeypatch, request):
    """Expose whichever connections a test asks for as AIRFLOW_CONN_* variables."""

    def _set(**conns: str) -> None:
        for conn_id, value in conns.items():
            monkeypatch.setenv(f"AIRFLOW_CONN_{conn_id.upper()}", value)

    return _set
