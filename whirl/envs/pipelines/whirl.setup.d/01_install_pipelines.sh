#!/usr/bin/env bash
# Sourced by the whirl entrypoint before Airflow starts.
# Make the pipeline library importable and install its extra dependencies with the
# official Airflow constraints (same versions as the production image).
echo "== Installing airflow_pipelines dependencies =="
pip install --quiet --no-cache-dir weaviate-client opentelemetry-exporter-otlp-proto-http \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")').txt"
export PYTHONPATH="/opt/pipelines/src:${PYTHONPATH:-}"
