# Airflow Pipelines — simple → normal → complex (RAG)

Real-life **Apache Airflow 3.3** pipelines modelled after *Data Pipelines with Apache Airflow*
(2nd ed.), including the chapter 14 RAG ingestion, built to production standards:

- **CeleryExecutor** (2 workers) + **Flower**
- **OpenTelemetry** → Prometheus (native histograms) / **Grafana** dashboard / Jaeger traces, alerts + runbooks
- **Tests**: unit, DAG, architecture, integration (real containers), e2e, **Whirl** — **100% branch coverage** (gate 97%)
- **Kubernetes** with **Helm**: official Airflow chart + a platform chart, dev/prod values, kind
- AI-assisted development harness: `.claude/` (rules, skills, quality gate) and `.agents/` (role charters)

| Level | DAG(s) | Highlights |
|-------|--------|------------|
| Simple | `simple_weather_daily` | interval timetable, HTTP → Postgres upsert, asset |
| Normal | `normal_orders_daily` → `normal_sales_report` | S3 sensor, dynamic mapping, quarantine + branch gate, FX, partition replace, SQL checks, asset-triggered KPIs |
| Complex | `complex_recipes_upload` → `complex_recipes_ingestion` | chunking, change detection, mapped embeddings, Weaviate upserts, retrieval check |

![Orders DAG](docs/assets/screenshots/airflow-normal_orders_daily-graph.png)

## Quick start

```bash
task env:create        # venv: Airflow 3.3.2 pinned by the official constraints
task check:all         # = CI: ruff, pyright, vulture, coverage ≥ 97%, import-linter, Helm render
task stack:up          # Airflow (Celery) + Flower + Postgres + RustFS + Weaviate + OTel/Prometheus/Grafana/Jaeger
task stack:seed        # partner orders (yesterday) + recipes (today)
```

Airflow <http://localhost:8080> (airflow/airflow) · Flower <http://localhost:5555> ·
Grafana <http://localhost:3000> (admin/admin) · Prometheus <http://localhost:9090> ·
Jaeger <http://localhost:16686> · RustFS <http://localhost:9001> (pipelines/pipelines123)

## More

| | |
|-|-|
| `task whirl:ci:all` | every DAG end-to-end in a fresh offline Whirl environment |
| `task test:integration` / `task test:e2e` | real-container adapters / REST API against a running stack |
| `task k8s:deploy` | kind cluster + Helm (`k8s/`) |
| `task docs:serve` | documentation (architecture, pipelines, testing, operations, runbooks, ADRs) |
| `task docs:screenshots` | regenerate the Playwright screenshots in `docs/assets/screenshots` |

![Grafana](docs/assets/screenshots/grafana-dashboard.png)
