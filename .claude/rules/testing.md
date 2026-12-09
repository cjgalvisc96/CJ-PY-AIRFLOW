# Rule: Testing

Enforced via `task test:coverage` and `task check:all`. Strategy: `docs/development/testing.md`.

## Coverage gate

- **≥ 97% branch coverage** over `src/airflow_pipelines` and `dags` (currently 100%). Never lower
  the threshold; `pragma: no cover` only for genuinely unreachable code, with a justification.

## Pyramid

| Tier | Where | Runs on |
|------|-------|---------|
| Unit | `tests/unit/` | in-memory fakes (`tests/support/fakes.py`), no Docker, no Airflow DB |
| DAG | `tests/dags/` | DagBag integrity + conventions; every TaskFlow callable invoked directly |
| Architecture | `tests/architecture/` | import-linter contracts |
| Integration | `tests/integration/` (`-m integration`) | real Postgres / RustFS / Weaviate via pytest-docker-tools |
| E2E | `tests/e2e/` (`-m e2e`) | REST API against compose, Whirl or Kubernetes |
| Whirl CI | `task whirl:ci:all` | each DAG in a fresh offline environment |

## Rules

- Tests are parallel-safe (xdist) and order-independent (pytest-randomly).
- No real external APIs (Open-Meteo, FX, OpenAI) outside e2e; Whirl uses MockServer.
- A new library function ships with unit tests (happy/edge/error); a new task with a DAG test; a new
  adapter with an integration test; a new DAG with a Whirl CI run.
