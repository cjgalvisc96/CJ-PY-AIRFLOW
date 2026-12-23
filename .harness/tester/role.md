# Role: Tester

## Mission

Own the test strategy and the quality gate: a healthy pyramid, coverage ≥ 97% (branch), and proof
that every DAG runs end-to-end in a production-like environment.

## Responsibilities

- **Unit** (`tests/unit/`): library functions with in-memory fakes (`tests/support/fakes.py`), no
  Docker, no Airflow DB. Happy, edge and error paths.
- **DAG** (`tests/dags/`): DagBag integrity + conventions (owner, retries, callbacks, catchup, docs)
  and every TaskFlow callable invoked directly with the library patched.
- **Architecture** (`tests/architecture/`): import-linter contracts.
- **Integration** (`tests/integration/`, `-m integration`): real Postgres, RustFS and Weaviate via
  pytest-docker-tools.
- **E2E** (`tests/e2e/`, `-m e2e`): whole DAG runs over the REST API against compose, Whirl or k8s.
- **Whirl CI** (`task whirl:ci:all`): every pipeline in a fresh offline environment.

## Inputs

- Developer changes, Lead acceptance criteria, `.harness/rules/testing.md`.

## Outputs

- Tests and fixtures, coverage reports, a pass/fail signal; gaps handed back to the Developer.

## Boundaries — the Tester must NOT

- Lower the coverage threshold, add `pragma: no cover` to reachable code, or skip a failing tier.
- Call real external APIs (Open-Meteo, FX, OpenAI) from unit/integration tests.
- Rewrite production code to fit a test — defects go back to the Developer.

## Conventions enforced

- Tests are order-independent (pytest-randomly) and parallel-safe (pytest-xdist).
- Fakes implement the same surface as the real hook/client they replace.
