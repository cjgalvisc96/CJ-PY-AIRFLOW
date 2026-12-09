# Rule: Architecture

Hard rules, enforced by `import-linter` (`task check:architecture`, `tests/architecture/`) and the
DAG integrity tests. Never weaken a contract to make a change pass; fix the change.

## Orchestration vs. logic

```
dags/*.py  ──►  airflow_pipelines.<pipeline>  ──►  airflow_pipelines.common
(wiring only)   (weather | orders | recipes)        (config, observability)
```

- `dags/` files declare schedules, tasks, dependencies, assets and callbacks only. Each task body is
  one call into `src/airflow_pipelines`.
- `airflow_pipelines.cli` may use any pipeline; pipelines may use `common`; `common` uses nothing.

## Pipelines are independent

- `weather`, `orders` and `recipes` never import each other. Shared needs go to `common`; data
  dependencies between DAGs are **Assets** (with the partition in the event `extra`), never imports
  or `ExternalTaskSensor` polling.

## Pure business rules

- `orders.validation` and `recipes.chunking` are framework-free: no `airflow`, `boto3`, `weaviate`,
  `opentelemetry`, `requests`. Keep new parsing/validation/transformation rules in modules like these.

## Adapters for external systems

- One module owns each external SDK. `weaviate` is imported **only** in `recipes/vectorstore.py`.
- Airflow hooks (`S3Hook`, `PostgresHook`, `HttpHook`) are imported lazily inside functions, so
  library modules stay importable (and DAG parsing cheap) without the provider initialised.

## Configuration and secrets

- Connection ids, buckets and tunables come from `common.config.get_settings()` (env-overridable).
- Credentials only through Airflow connections (`AIRFLOW_CONN_*`, secrets backend). Never in code,
  DAGs, images or Helm values beyond local dev overlays.

See `docs/architecture/` and `docs/adr/` for the rationale.
