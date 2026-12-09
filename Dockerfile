# Production image: official Airflow + our library + DAGs baked in.
# Used by docker compose (dev), CI and the Helm chart (Kubernetes).
ARG AIRFLOW_VERSION=3.3.2
ARG PYTHON_VERSION=3.12
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

ARG AIRFLOW_VERSION
ARG PYTHON_VERSION
ENV PIPELINES_HOME=/opt/pipelines

COPY --chown=airflow:root pyproject.toml README.md ${PIPELINES_HOME}/
COPY --chown=airflow:root src ${PIPELINES_HOME}/src

# Always install against the official constraints so provider versions stay consistent.
RUN pip install --no-cache-dir \
      "apache-airflow[otel,statsd]==${AIRFLOW_VERSION}" \
      "${PIPELINES_HOME}" \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

COPY --chown=airflow:root dags ${AIRFLOW_HOME}/dags
