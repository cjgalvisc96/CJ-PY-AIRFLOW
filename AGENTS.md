# CJ-PY-AIRFLOW — instructions for AI agents

Real-life Apache Airflow 3.3 pipelines (simple → normal → complex RAG, book chapter 14) with
CeleryExecutor + Flower, OpenTelemetry → Prometheus/Grafana/Jaeger, Whirl/Docker testing and Helm.

Read and follow these before changing anything (they are hard rules, enforced by tooling):

- @.harness/rules/architecture.md
- @.harness/rules/airflow.md
- @.harness/rules/coding-style.md
- @.harness/rules/testing.md

Team charters: `.harness/README.md`. Procedures: `.harness/skills/`. Gate: `.harness/commands/quality-gate.md`.

## Commands (Taskfile)

- `task env:create` — venv with Airflow 3.3.2 pinned by the official constraints
- `task check:all` — lint, types, dead code, coverage ≥ 97%, import contracts, Helm render (= CI)
- `task test:integration` / `task test:e2e` — Docker-backed tiers
- `task stack:up` / `task stack:seed` — local Celery stack with observability
- `task whirl:ci DAG=<dag_id>` / `task whirl:ci:all` — offline end-to-end run per DAG
- `task k8s:deploy` — kind + Helm (official Airflow chart + `pipelines-platform` chart)
- `task docs:screenshots` — Playwright screenshots of every UI for the docs
