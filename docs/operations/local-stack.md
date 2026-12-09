# Local stack (docker compose, CeleryExecutor)

```bash
task stack:up          # build the image and start everything (waits for health checks)
task stack:seed        # partner orders (yesterday) + recipes (today)
task stack:scale -- 4  # 4 Celery workers
task stack:down        # stop and delete volumes
```

| Service | Purpose |
|---------|---------|
| `airflow-apiserver`, `-scheduler`, `-dag-processor`, `-triggerer` | Airflow 3.3 control plane (SimpleAuthManager, `airflow`/`airflow`) |
| `airflow-worker` ×2 | Celery workers (`worker_concurrency` 16 each) |
| `redis` / `postgres` | Celery broker / metadata DB + result backend |
| `flower` | Celery monitoring on :5555, also scraped by Prometheus |
| `warehouse` | Postgres for business tables (:5434) |
| `s3` | RustFS S3 API :9000, console :9001 |
| `weaviate` | vector store :8085 (gRPC :50051) |
| `otel-collector` → `prometheus`, `jaeger` → `grafana` | observability (see [Observability](observability.md)) |

Connections are injected as `AIRFLOW_CONN_*` environment variables in `compose.yaml`; nothing is
stored in the metadata DB. Set `PIPELINES_EMBEDDING_PROVIDER=openai` and `OPENAI_API_KEY` in `.env`
to use real embeddings.

![Flower](../assets/screenshots/flower-workers.png)
