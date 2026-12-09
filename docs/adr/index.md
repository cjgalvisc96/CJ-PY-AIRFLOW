# Architecture Decision Records

Decisions that are expensive to reverse. Format: context → decision → consequences. A superseded
ADR stays, marked as such, with a link to its replacement.

| # | Decision | Status |
|---|----------|--------|
| [0001](0001-thin-dags-library.md) | Thin DAGs over a tested library (TaskFlow, not DockerOperator) | Accepted |
| [0002](0002-celery-executor.md) | CeleryExecutor + Flower | Accepted |
| [0003](0003-rustfs-s3.md) | RustFS as the local S3 | Accepted |
| [0004](0004-self-provided-vectors.md) | Embeddings computed in Airflow, self-provided vectors in Weaviate | Accepted |
| [0005](0005-otel-prometheus-otlp.md) | OpenTelemetry pushed to Prometheus' OTLP receiver | Accepted |
| [0006](0006-whirl.md) | Whirl for offline end-to-end runs | Accepted |
| [0007](0007-helm-official-chart.md) | Official Airflow chart + own platform chart | Accepted |
