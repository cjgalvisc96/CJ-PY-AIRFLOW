# Airflow Pipelines

Three production-style pipelines on **Apache Airflow 3.3**, growing in complexity, modelled after
*Data Pipelines with Apache Airflow* (2nd ed.) and its chapter 14 RAG example:

| Level | DAG(s) | What it shows |
|-------|--------|---------------|
| **Simple** | `simple_weather_daily` | Interval timetable, HTTP → transform → idempotent Postgres upsert, Asset |
| **Normal** | `normal_orders_daily` → `normal_sales_report` | Sensor (reschedule), dynamic task mapping, validation + quarantine, branch gate, FX enrichment, partition replace, SQL checks, asset-triggered reporting |
| **Complex** | `complex_recipes_upload` → `complex_recipes_ingestion` | Chapter 14 RAG ingestion: chunking, change detection, mapped embeddings, Weaviate upserts, retrieval smoke test |

Everything runs the same way in three places — **docker compose** (CeleryExecutor with 2 workers +
Flower), **Whirl** (offline, MockServer replaces public APIs) and **Kubernetes** (official Helm
chart) — and is observed through **OpenTelemetry → Prometheus / Grafana / Jaeger**.

![DAG list](assets/screenshots/airflow-dags.png)

## Quick start

```bash
task env:create          # .venv with Airflow 3.3.2 pinned by the official constraints
task check:all           # lint, types, dead code, coverage ≥ 97%, import contracts, Helm render
task stack:up            # Airflow + Celery + Flower + data services + observability
task stack:seed          # partner orders for yesterday, recipes for today
```

| UI | URL | Login |
|----|-----|-------|
| Airflow | <http://localhost:8080> | airflow / airflow |
| Flower | <http://localhost:5555> | — |
| Grafana | <http://localhost:3000> | admin / admin |
| Prometheus | <http://localhost:9090> | — |
| Jaeger | <http://localhost:16686> | — |
| RustFS (S3) | <http://localhost:9001> | pipelines / pipelines123 |

## Repository map

```
dags/                     # thin DAG files (wiring only)
src/airflow_pipelines/    # library: common/, weather/, orders/, recipes/, cli.py
tests/                    # unit, dags, architecture, integration, e2e
whirl/envs/pipelines/     # offline Whirl environment (MockServer, RustFS, Weaviate, Postgres)
docker/                   # compose configs: OTel collector, Prometheus, Grafana provisioning
k8s/                      # kind config, official-chart values, pipelines-platform chart, deploy.sh
scripts/screenshots.py    # Playwright screenshots for these docs
.harness/  AGENTS.md      # AI-assisted development harness (rules, skills, role charters)
.claude/  CLAUDE.md      # symlinks into .harness/ and AGENTS.md
```
