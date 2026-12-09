# Testing

```mermaid
flowchart BT
  U["Unit — tests/unit (fakes, no Docker)"] --> D["DAG — tests/dags (DagBag + every callable)"]
  D --> A["Architecture — import-linter"]
  A --> I["Integration — Postgres / RustFS / Weaviate containers"]
  I --> E["E2E — REST API against compose / Whirl / k8s"]
  E --> W["Whirl CI — every DAG in a fresh offline env"]
```

| Tier | Command | Runs on |
|------|---------|---------|
| Unit + DAG + architecture | `task test:coverage` | in-process, xdist (4 workers), random order, **branch coverage ≥ 97%** (currently 100%) |
| Integration | `task test:integration` | `pytest-docker-tools`: Postgres 16, RustFS 1.0.7, Weaviate 1.33 on random ports |
| E2E | `task test:e2e` | Airflow REST API v2 (`tests/support/airflow_api.py`): triggers DAGs, waits for states, follows asset-triggered runs |
| Whirl | `task whirl:ci:all` | each DAG in a fresh Whirl environment with MockServer instead of public APIs |

## Unit tier

Hooks and clients are replaced by in-memory fakes in `tests/support/fakes.py` (S3 buckets, Postgres
connections, HTTP responses, Weaviate collections) with the same surface as the real thing. No Airflow
metadata DB is required.

## DAG tier

- `test_dag_integrity.py` loads the `DagBag` (no import errors) and checks conventions on every DAG and
  task: owner, retries ≥ 1, `on_failure_callback`, `catchup=False`, `max_active_runs=1`, tags,
  description and `doc_md`.
- One test module per DAG asserts the structure (dependencies, mapping, branch targets, outlets) and
  calls every TaskFlow `python_callable` directly with the library patched, including the asset
  event / params precedence of `resolve_partition` and `resolve_dates`.

## Integration tier

Proves the adapters against real engines: idempotent upserts and partition replacement in Postgres
(run twice, same result), the orders flow through S3, and Weaviate collection creation, upsert,
change detection, search and delete.

## Whirl

[Whirl](https://github.com/godatadriven/whirl) runs Airflow in Docker with the DAG folder mounted
and replicas of every external system. `whirl/envs/pipelines/` provides Postgres, RustFS, Weaviate
and a MockServer with Open-Meteo and FX expectations; the setup scripts install the library and seed
data, so the whole pipeline runs offline and deterministically.

```bash
task whirl:ci DAG=normal_orders_daily   # exit code 0 = DAG run succeeded
task whirl:start                        # interactive, UI on http://localhost:5000 (admin/admin)
```
