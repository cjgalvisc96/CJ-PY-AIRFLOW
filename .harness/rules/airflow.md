# Rule: Airflow 3 idioms

## Idempotency and partitions

- Every task can be re-run or backfilled safely: upsert on natural keys, replace a whole partition in
  one transaction, use content-hash ids (`recipes.chunking.stable_uuid`).
- A run processes an explicit partition: `{{ data_interval_start | ds }}` for interval timetables,
  the asset event `extra` for asset-scheduled DAGs, or `params` for manual re-runs. Never
  `datetime.now()` inside task logic.

## Parse time is cheap

- No network, DB or heavy work at module import. Settings are read with `get_settings()`; hooks are
  created inside task functions.

## TaskFlow pitfalls

- Don't name a TaskFlow argument after a context variable (`ds`, `params`, `ti`, `outlet_events`,
  `triggering_asset_events`) unless you mean the context value. Use `day`, `partition`...
- Return small JSON-serialisable values (keys, counts, plans) through XCom; pass data through S3.
- Dynamic task mapping for fan-out (`.partial(...).expand(...)`), throttled with
  `max_active_tis_per_dagrun`.
- psycopg3: one statement per parameterised query; pass a list of statements to
  `SQLExecuteQueryOperator`.

## Every DAG declares

- `default_args=default_args(owner=...)` (retries with exponential backoff, execution timeout,
  `on_failure_callback`), `catchup=False`, `max_active_runs=1`, `tags`, `description`, `doc_md`,
  and DAG-level `on_success_callback` / `on_failure_callback`.

## Data quality

- Validate early (quarantine bad records with reasons), gate with a branch, and check the loaded
  data with `SQLColumnCheckOperator` / `SQLTableCheckOperator` before publishing the asset.
