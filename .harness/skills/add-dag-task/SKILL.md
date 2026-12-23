---
name: add-dag-task
description: >-
  Add a step to an existing pipeline: a library function with tests, a one-line TaskFlow task in the
  DAG, wiring, and a DAG test that calls it.
---

# Skill: Add a task to an existing DAG

1. **Function first** — add it to `src/airflow_pipelines/<pipeline>/` (pure module if it has no I/O).
   Make it idempotent and partition-aware; wrap I/O in `@traced`; count records with `record_rows`.
2. **Unit tests** — happy/edge/error paths with fakes from `tests/support/fakes.py`.
3. **Wire the task** — in the DAG, a `@task` whose body is one call into the function. Arguments are
   XComArgs or templates (`"{{ data_interval_start | ds }}"`); never name an argument `ds`/`params`.
   - Fan-out → `.partial(...).expand(...)` with `max_active_tis_per_dagrun`.
   - Decision → `@task.branch` returning task ids; downstream joins need `trigger_rule="none_failed"`.
   - SQL → `SQLExecuteQueryOperator` (list of statements), checks → `SQLColumnCheckOperator`.
4. **DAG test** — extend `tests/dags/test_<dag>.py`: structure (upstream/downstream) and invoke
   `dag.get_task("<id>").python_callable(...)` with the library function monkeypatched.
5. **Verify** — `task check:all` and `task whirl:ci DAG=<dag_id>`.
