---
name: add-pipeline
description: >-
  Add a new data pipeline: an independent library package in src/airflow_pipelines, a thin DAG,
  import-linter coverage, unit/DAG/integration tests, Whirl replicas, dashboard panels and docs.
---

# Skill: Add a pipeline

Use when a genuinely new data flow is needed (new source or new product). If it extends an existing
flow, use `add-dag-task` instead (YAGNI).

## Steps

1. **Library package** `src/airflow_pipelines/<name>/`
   - `__init__.py` with a one-line docstring.
   - Pure rules (parsing/validation/transformation) in a framework-free module.
   - I/O steps in `pipeline.py` as plain functions taking ids from `get_settings()`; hooks imported
     inside the functions; `@traced("<name>.<step>")` around I/O; `record_rows(PIPELINE, stage, n)`.
   - New settings → `common/config.py` (env-overridable, safe default).
2. **Contracts** — add the package to the middle layer in `[tool.importlinter]`
   (`weather | orders | recipes | <name>`) and, if it has pure modules, to the purity contract.
3. **DAG** `dags/<level>_<name>_<cadence>.py` — TaskFlow, one library call per task, explicit
   partition, `default_args(owner=...)`, callbacks, tags, `doc_md`, `catchup=False`,
   `max_active_runs=1`; publish an Asset if others consume its output.
4. **Tests** — `tests/unit/<name>/` (fakes), `tests/dags/test_<dag>.py` (call every callable),
   `tests/integration/` if it talks to a new system; extend `tests/support/fakes.py` if needed.
5. **Environments** — connection in `compose.yaml`, `whirl/envs/pipelines/.whirl.env` (pointing at a
   replica/MockServer expectation) and `k8s/values/airflow/values-dev.yaml` secret.
6. **Observability** — panels in `k8s/charts/pipelines-platform/files/grafana/*.json`, alert if it
   has a data-quality ratio, runbook entry.
7. **Docs** — `docs/pipelines/<name>.md`, add to `mkdocs.yml`, re-run `task docs:screenshots`.

## Verify

```bash
task check:all && task test:integration && task whirl:ci DAG=<dag_id>
```
