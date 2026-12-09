# Observability

```mermaid
flowchart LR
  A[Airflow scheduler / dag-processor / workers] -- "OTLP http (metrics + traces)" --> C[OTel Collector]
  L[airflow_pipelines.common.observability] -- reuses Airflow's providers --> C
  C -- "otlphttp → /api/v1/otlp" --> P[Prometheus]
  C -- OTLP gRPC --> J[Jaeger]
  P -- scrape --> F[Flower] & WV[Weaviate] & R[redis_exporter]
  P --> G[Grafana]
  J --> G
```

## Configuration

Airflow 3.3 reads the standard OpenTelemetry variables:

```
AIRFLOW__METRICS__OTEL_ON=True   AIRFLOW__TRACES__OTEL_ON=True
OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318
OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
OTEL_TRACES_EXPORTER=otlp_proto_http      # default would be gRPC
OTEL_SERVICE_NAME=airflow
```

Airflow emits **exponential histograms** (task and DAG-run durations). The collector pushes metrics
to Prometheus' native OTLP receiver (`--web.enable-otlp-receiver`), which stores them as native
histograms ([ADR 0005](../adr/0005-otel-prometheus-otlp.md)).

## Business telemetry

`airflow_pipelines.common.observability`:

| API | Emits |
|-----|-------|
| `@traced("orders.validate_file", ...)` | span with attributes, exception recorded, status ERROR on failure |
| `span(name, **attrs)` | context-manager span |
| `record_rows(pipeline, stage, n)` | counter `pipeline_rows_total{pipeline, stage}` (extracted, validated, rejected, loaded, embedded...) |
| `default_args(owner)` → `on_task_failure` | counter `pipeline_task_failures_total{dag_id, task_id}` + structured log |
| DAG `on_success/on_failure_callback` | counter `pipeline_dagrun_finished_total{dag_id, state}` |

Inside a task, Airflow has already set the global tracer/meter providers, so business spans become
children of Airflow's `task_run` span and everything appears in one trace.

!!! note "Querying task-scoped counters"
    Every task runs in its own process with its own `service.instance.id`, so task-scoped counters and
    histograms are short-lived series with a single sample. `rate()`/`increase()` need two samples
    and return nothing; the dashboard and alerts aggregate with
    `sum(last_over_time(metric[$__range]))` instead.

## Dashboard

`Airflow Pipelines Overview` (`k8s/charts/pipelines-platform/files/grafana/airflow-pipelines.json`,
shared by compose and Helm): platform health, task outcomes, duration p95 from native histograms,
Celery/broker, business volumes and data quality.

![Grafana](../assets/screenshots/grafana-dashboard.png)

## Alerts

`k8s/charts/pipelines-platform/files/prometheus/alerts.yml` — every alert links to a
[runbook](runbooks.md).

![Alerts](../assets/screenshots/prometheus-alerts.png)
