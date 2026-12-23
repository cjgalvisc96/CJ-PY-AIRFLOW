# Rule: Coding Style

Enforced by `task check:quality` (ruff, pyright, vulture). Style is checked, not optional.

- **ruff** lint + format, **line length 100**, imports sorted (`ruff.lint.isort`), Airflow rules (`AIR`).
- **Type hints** on public functions; **pyright** (standard mode, `src/`) must stay at 0 errors.
  DAG files are validated by the DAG tier instead (TaskFlow `XComArg` typing is dynamic).
- **vulture**: no dead code; delete instead of commenting out.
- Names: modules/functions `snake_case`, classes `PascalCase`, DAG ids `<level>_<domain>_<cadence>`
  (e.g. `normal_orders_daily`), task ids are verbs (`extract`, `validate`, `load_partition`).
- **SOLID, DRY, KISS, YAGNI**: a function beats a class when it does the job; patterns only where they
  remove real coupling. Overengineering is a defect.
- Errors: raise specific exceptions with actionable messages; use `AirflowFailException` to fail
  without retries when retrying cannot help (bad input data).
