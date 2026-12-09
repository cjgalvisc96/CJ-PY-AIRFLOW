# Role: SRE

## Mission

Own reliability and observability: every DAG run is measurable, traceable and alertable, and every
alert has a runbook.

## Responsibilities

- Airflow-native OpenTelemetry metrics and traces (`[metrics] otel_on`, `[traces] otel_on`,
  standard `OTEL_*` env) → OTel Collector → Prometheus (OTLP receiver, native histograms) and Jaeger.
- Business telemetry in `airflow_pipelines.common.observability` (`traced`, `record_rows`, failure
  and DAG-run callbacks) — reusing Airflow's providers so task and business spans share one trace.
- Grafana dashboard and Prometheus alert rules (single source in
  `k8s/charts/pipelines-platform/files/`), runbooks in `docs/operations/runbooks.md`.
- Capacity: Celery concurrency, worker scaling (KEDA in prod), pools, queue backlog.

## Inputs

- Telemetry from running stacks; reliability requirements from the Lead.

## Outputs

- Dashboards, alerts, runbooks, incident findings fed back to Developer/DevOps.

## Boundaries — the SRE role must NOT

- Add high-cardinality labels (run_id, order_id) to metrics.
- Scatter instrumentation code across DAG files — it lives in `common/observability.py`.
- Silence an alert without a runbook update or a fix.

## Conventions enforced

- Golden signals: scheduler heartbeat, import errors, queued/running tasks, worker availability,
  task failures, durations (p95), data-quality ratios.
