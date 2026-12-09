# Architecture

## Orchestration vs. logic

```mermaid
flowchart LR
  subgraph dags["dags/ (wiring only)"]
    W[simple_weather_daily]
    O[normal_orders_daily]
    R[normal_sales_report]
    U[complex_recipes_upload]
    I[complex_recipes_ingestion]
  end
  subgraph lib["src/airflow_pipelines"]
    weather
    orders
    recipes
    common["common (config, observability)"]
    cli
  end
  W --> weather
  O --> orders
  R --> orders
  U --> recipes
  I --> recipes
  weather --> common
  orders --> common
  recipes --> common
  cli --> orders
  cli --> recipes
```

- **DAG files** declare schedules, dependencies, assets, retries and callbacks. Every task body is a
  single call into the library, so business logic is testable without a scheduler
  ([ADR 0001](../adr/0001-thin-dags-library.md)).
- **Pipelines are independent** (`weather`, `orders`, `recipes`); they share only `common`.
- **Pure modules** (`orders.validation`, `recipes.chunking`) import no framework or SDK.
- **Adapters**: `weaviate` lives only in `recipes/vectorstore.py`; Airflow hooks are imported inside
  functions so library imports (and DAG parsing) stay cheap.

All of this is enforced by `import-linter` contracts in `pyproject.toml` (`task check:architecture`).

## Data flow between DAGs: Assets

```mermaid
flowchart LR
  O[normal_orders_daily] -- "fact_orders {order_date}" --> R[normal_sales_report]
  U[complex_recipes_upload] -- "s3://recipes/raw {ds, files}" --> I[complex_recipes_ingestion]
  I -- "weaviate://Recipes" --> X((consumers))
  W[simple_weather_daily] -- "weather_daily" --> Y((consumers))
```

Producers attach the partition to the asset event `extra`; consumers read it from
`triggering_asset_events`, so a downstream run always processes exactly the partition that changed
(no `ExternalTaskSensor` polling, no shared code).

## Runtime

```mermaid
flowchart LR
  subgraph airflow[Airflow 3.3 — CeleryExecutor]
    api[api-server] --- sched[scheduler] --- dp[dag-processor] --- trig[triggerer]
    sched -- tasks --> redis[(Redis broker)] --> w1[worker 1] & w2[worker 2]
    flower[Flower] --- redis
  end
  w1 & w2 --> wh[(Warehouse Postgres)] & s3[(RustFS / S3)] & wv[(Weaviate)]
  w1 & w2 -. OTLP .-> col[OTel Collector]
  sched -. OTLP .-> col
  col -- metrics --> prom[Prometheus] --> graf[Grafana]
  col -- traces --> jae[Jaeger]
  prom -- scrape --> flower
```

## Cross-cutting principles

| Principle | How |
|-----------|-----|
| Idempotency | upserts on natural keys, delete+insert per partition in one transaction, content-hash UUIDs |
| Explicit partitions | `data_interval_start`, asset event `extra`, or `params` — never `now()` |
| Fail fast on bad data | `AirflowFailException` (no retries) for data problems, retries with exponential backoff for I/O |
| Data quality | validation + quarantine with reasons, branch gate, `SQLColumnCheckOperator` / `SQLTableCheckOperator` |
| No secrets in code | `AIRFLOW_CONN_*` env / Kubernetes Secrets; ids from `common.config.get_settings()` |
| Observable | Airflow native OTel metrics + traces, business spans and row counters in `common.observability` |
