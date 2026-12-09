# 0005 — OpenTelemetry pushed to Prometheus' OTLP receiver

**Status:** Accepted

## Context

Airflow 3.3 emits metrics and traces natively over OpenTelemetry (StatsD is legacy). Its duration
metrics are **exponential histograms**, which the collector's `prometheus` (pull) exporter drops.
Task processes are short-lived, so pull-based scraping of workers would miss most data anyway.

## Decision

- Airflow and our library export OTLP/HTTP to an OpenTelemetry Collector.
- The collector pushes metrics to Prometheus' native OTLP endpoint (`--web.enable-otlp-receiver`,
  `/api/v1/otlp`), stored as native histograms; traces go to Jaeger.
- Our business telemetry reuses the global providers Airflow installs in task processes.

## Consequences

- Durations keep full resolution (`histogram_quantile` over native histograms).
- Every task process is its own OTel resource (`service.instance.id`), so task-scoped counters are
  single-sample series: queries use `sum(last_over_time(...))` instead of `rate`/`increase`.
- The official Helm chart's trace settings are bypassed (see `k8s/values/airflow/values.yaml`)
  because chart 1.22.0 pairs a gRPC exporter with the HTTP endpoint.
