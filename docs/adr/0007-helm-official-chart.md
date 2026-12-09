# 0007 — Official Airflow chart + own platform chart

**Status:** Accepted

## Context

Airflow on Kubernetes needs migrations, secrets, Celery, Flower, PgBouncer, KEDA and more; the
pipelines additionally need S3, a warehouse, Weaviate and the observability stack.

## Decision

- Deploy Airflow with the **official** `apache-airflow/airflow` chart (pinned 1.22.0), configured
  only through values (`k8s/values/airflow/values{,-dev,-prod}.yaml`).
- Package the supporting services in a small own chart, `pipelines-platform`, which reuses the
  Grafana dashboard and alert rules used by compose (single source of truth).
- The image bakes in the library and DAGs; no git-sync.

## Consequences

- Upgrades of the Airflow deployment follow upstream; we own only values.
- Prod swaps in-cluster data services for managed ones (`enabled: false`) and keeps the same values
  structure. `task check:helm` renders both environments and rejects duplicate env vars.
