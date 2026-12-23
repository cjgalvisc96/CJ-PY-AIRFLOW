# Getting started

## Prerequisites

`uv`, `docker` (with compose v2), [`task`](https://taskfile.dev). For Kubernetes: `kind`, `kubectl`,
`helm`.

```bash
task env:create     # Python 3.14 venv, Airflow 3.3.2 + providers pinned by the official constraints
task check:all      # what CI runs
```

## Daily loop

1. Change library code in `src/airflow_pipelines/<pipeline>/` with unit tests next to it in
   `tests/unit/<pipeline>/`.
2. Wire it in the DAG (one call per task) and extend `tests/dags/test_<dag>.py`.
3. `task check:all`, then `task whirl:ci DAG=<dag_id>` for the DAG you touched.
4. Try it with the full stack: `task stack:up`, `task stack:seed`, trigger in the UI.

The compose stack mounts `dags/` and `src/airflow_pipelines/` into the containers, so code changes
are picked up without rebuilding the image.

## Conventions

The hard rules live in `.harness/rules/` (architecture, Airflow idioms, coding style, testing) and the
recurring procedures in `.harness/skills/` (`add-pipeline`, `add-dag-task`). They apply to humans and
agents alike.
