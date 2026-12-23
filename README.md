# Airflow Pipelines — simple → normal → complex (RAG)

Three real-life data pipelines on **Apache Airflow 3.3**, from a single HTTP-to-Postgres job up to
the RAG ingestion pipeline of chapter 14 of *Data Pipelines with Apache Airflow* (2nd ed.).
They are built the way you would run them in production: CeleryExecutor, OpenTelemetry
observability, a full test pyramid and Helm charts for Kubernetes.

| | |
|-|-|
| **Runtime** | Airflow 3.3.2 · Python 3.14 · CeleryExecutor (2 workers) + Flower |
| **Data** | Postgres warehouse · S3 (RustFS locally) · Weaviate vector store |
| **Observability** | OpenTelemetry → Prometheus (native histograms) · Grafana dashboard · Jaeger traces · alerts with runbooks |
| **Quality** | 100% branch coverage (gate 97%) · ruff · pyright · vulture · import-linter contracts |
| **Testing** | unit · DAG · architecture · integration (real containers) · e2e (REST API) · Whirl (offline end to end) |
| **Deployment** | docker compose · Whirl · Kubernetes with the official Airflow chart + a platform chart |

![Orders DAG graph](docs/assets/screenshots/airflow-normal_orders_daily-graph.png)

## The pipelines

| Level | DAG(s) | What it shows |
|-------|--------|---------------|
| **Simple** | `simple_weather_daily` | Interval timetable, Open-Meteo API → transform → idempotent upsert, publishes an asset |
| **Normal** | `normal_orders_daily` → `normal_sales_report` | S3 sensor in reschedule mode, dynamic task mapping, validation with quarantine, branch quality gate, FX enrichment, atomic partition replace, SQL column/table checks, asset-triggered KPI report |
| **Complex** | `complex_recipes_upload` → `complex_recipes_ingestion` | Book chapter 14: chunking, content-hash ids, change detection, embeddings mapped per recipe, Weaviate upserts, retrieval smoke test |

DAGs depend on each other only through **Assets**, and each producer puts the partition in the
asset event, so the consumer processes exactly that day. Every task is idempotent: re-running or
backfilling a day gives the same result.

More detail: [simple](docs/pipelines/simple-weather.md) ·
[normal](docs/pipelines/normal-orders.md) · [complex](docs/pipelines/complex-recipes-rag.md)

## Architecture

```mermaid
flowchart LR
  subgraph dags["dags/ — wiring only"]
    D1[simple_weather_daily]
    D2[normal_orders_daily]
    D3[complex_recipes_*]
  end
  subgraph lib["src/airflow_pipelines — tested library"]
    weather
    orders
    recipes
    common["common: config, observability"]
  end
  D1 --> weather
  D2 --> orders
  D3 --> recipes
  weather & orders & recipes --> common
  orders --> PG[(Warehouse)] & S3[(S3)]
  weather --> PG
  recipes --> S3 & WV[(Weaviate)]
```

- DAG files only declare schedules, dependencies, assets and callbacks. Each task body is one call
  into `src/airflow_pipelines`, so the business logic is tested without a scheduler.
- The `weather`, `orders` and `recipes` packages never import each other. The validation and
  chunking rules use no frameworks. Weaviate is used in exactly one adapter module.
- `import-linter` enforces these rules in CI. See [docs/architecture](docs/architecture/overview.md)
  and the [ADRs](docs/adr/index.md).

## Quick start

**Prerequisites:** [uv](https://docs.astral.sh/uv/), Docker with Compose v2, and
[Task](https://taskfile.dev). For Kubernetes you also need `kind`, `kubectl` and `helm`.

```bash
task env:create     # .venv with Airflow 3.3.2 + providers, pinned by the official constraints
task check:all      # the CI gate: lint, types, dead code, coverage ≥ 97%, contracts, Helm render
task stack:up       # Airflow (Celery) + Flower + Postgres + RustFS + Weaviate + observability
task stack:seed     # simulate the partner order drop (yesterday) and recipe uploads (today)
```

New DAGs start paused. Unpause them in the UI, then trigger `simple_weather_daily`,
`normal_orders_daily` and `complex_recipes_upload`. The downstream DAGs run on their own
through the assets.

| UI | URL | Login |
|----|-----|-------|
| Airflow | <http://localhost:8080> | `airflow` / `airflow` |
| Flower | <http://localhost:5555> | — |
| Grafana | <http://localhost:3000> | `admin` / `admin` |
| Prometheus | <http://localhost:9090> | — |
| Jaeger | <http://localhost:16686> | — |
| RustFS (S3 console) | <http://localhost:9001> | `pipelines` / `pipelines123` |

The stack mounts `dags/` and `src/airflow_pipelines/` into the containers, so code changes show up
without rebuilding the image. Embeddings use a deterministic local hashing model by default. To use
OpenAI, set `PIPELINES_EMBEDDING_PROVIDER=openai` and `OPENAI_API_KEY` in `.env`.

## Testing

| Tier | Command | Runs against |
|------|---------|--------------|
| Unit + DAG + architecture | `task test:coverage` | in-memory fakes, DagBag integrity and conventions, import contracts — parallel, random order |
| Integration | `task test:integration` | real Postgres 16, RustFS and Weaviate containers |
| E2E | `task test:e2e` | Airflow REST API of a running stack: triggers DAGs and follows asset-triggered runs |
| Whirl | `task whirl:ci DAG=<id>` / `task whirl:ci:all` | each DAG in a fresh offline environment, with MockServer in place of the public APIs |

`task check:all` is exactly what CI runs (`.github/workflows/ci.yml`). CI also runs the integration
tier, a Whirl job per DAG and the image build. See [docs/development/testing.md](docs/development/testing.md).

## Observability

Airflow 3.3 exports its own metrics and traces over OpenTelemetry. The library adds business spans
(`@traced`) and row counters (`pipeline_rows_total`), which land in the same traces. An OTel
Collector pushes metrics to Prometheus' OTLP receiver, so duration histograms keep full resolution,
and sends traces to Jaeger.

| | |
|-|-|
| ![Grafana](docs/assets/screenshots/grafana-dashboard.png) | ![Jaeger trace](docs/assets/screenshots/jaeger-trace.png) |

There are alert rules for scheduler heartbeat, DAG import errors, starving tasks, Celery workers
and backlog, task failures and the orders rejection ratio. Each alert links to its
[runbook](docs/operations/runbooks.md).

## Kubernetes

```bash
task k8s:deploy          # kind cluster + image + two Helm releases
task k8s:seed
task k8s:port-forward    # Airflow :8090 · Flower :5556 · Grafana :3002 · Prometheus :9091 · Jaeger :16687
task k8s:e2e
```

- **`airflow` release:** the official `apache-airflow/airflow` chart 1.22.0, configured only through
  `k8s/values/airflow/values{,-dev,-prod}.yaml`. Prod adds an external DB with PgBouncer,
  KEDA-scaled workers, PDBs and remote logs.
- **`platform` release:** `k8s/charts/pipelines-platform`, containing the warehouse, RustFS,
  Weaviate, Prometheus, Grafana and Jaeger. It reuses the same dashboard and alert files as compose.

> **Status:** both charts lint and render for dev and prod in CI. On kind, everything starts except
> the Airflow API server, which is still crash-looping. Getting it healthy is the open item.

## Project layout

```
dags/                       thin DAG files
src/airflow_pipelines/      library: common/, weather/, orders/, recipes/, cli.py
tests/                      unit/, dags/, architecture/, integration/, e2e/, support/
whirl/envs/pipelines/       offline Whirl environment (MockServer, RustFS, Weaviate, Postgres)
docker/                     compose configs: OTel Collector, Prometheus, Grafana provisioning
k8s/                        kind config, official-chart values, pipelines-platform chart, deploy.sh
scripts/                    Playwright screenshots, Helm env lint
docs/                       mkdocs site: architecture, pipelines, testing, operations, ADRs
.harness/  AGENTS.md       AI-assisted development harness: rules, skills, quality gate, role charters
.claude/  CLAUDE.md       symlinks into .harness/ and AGENTS.md
```

## Documentation

```bash
task docs:serve          # http://localhost:8008
task docs:screenshots    # regenerate docs/assets/screenshots with Playwright (stack must be up)
```

## Contributing

Read the hard rules in [`.harness/rules/`](.harness/rules/) first. For a new pipeline or a new task,
follow the steps in [`.harness/skills/`](.harness/skills/). A change is done when `task check:all` is
green and the affected DAGs pass `task whirl:ci`.
