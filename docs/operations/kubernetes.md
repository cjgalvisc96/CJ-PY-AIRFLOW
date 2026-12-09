# Kubernetes (Helm)

Two Helm releases ([ADR 0007](../adr/0007-helm-official-chart.md)):

| Release | Chart | Namespace | Contents |
|---------|-------|-----------|----------|
| `platform` | `k8s/charts/pipelines-platform` (ours) | `platform` | warehouse Postgres, RustFS + bucket hook Job, Weaviate, Prometheus (OTLP receiver + alerts), Grafana (dashboard provisioned from the same JSON as compose), Jaeger |
| `airflow` | `apache-airflow/airflow` **1.22.0** (official) | `airflow` | CeleryExecutor, 2 workers, Flower, the chart's OTel Collector (0.140, our pipeline config), metadata Postgres |

```bash
task k8s:deploy          # kind cluster (1 control plane + 2 workers), image build + load, both releases
task k8s:seed            # seed orders and recipes inside the cluster
task k8s:port-forward    # Airflow :8090, Flower :5556, Grafana :3002, Prometheus :9091, Jaeger :16687
task k8s:e2e             # e2e tier against the cluster
task k8s:down
```

## Values layout

```
k8s/values/airflow/values.yaml        # base: image, Celery, Flower, OTel, connections from a Secret
k8s/values/airflow/values-dev.yaml    # kind: bundled Postgres, dev connection Secret
k8s/values/airflow/values-prod.yaml   # prod: external DB + PgBouncer, KEDA workers, PDBs, HA, remote logs, ingress
k8s/charts/pipelines-platform/values{,-dev,-prod}.yaml
```

- The image bakes in the library and the DAGs (no git-sync): one immutable artifact per commit.
- Pipeline connections come from the `airflow-pipelines-connections` Secret through `extraEnvFrom`;
  in dev the chart creates it (`extraSecrets`), in prod it is managed by External Secrets.
- Prod disables the in-cluster data services of the platform chart (managed Postgres/S3/Weaviate
  Cloud) and keeps only observability.
- `task check:helm` lints and renders both releases for dev and prod in CI.
