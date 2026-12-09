# Screenshots

Every image in these docs is captured by `scripts/screenshots.py` with Playwright against a running
stack, so they can be regenerated after any UI change:

```bash
task stack:up && task stack:seed       # and let the DAGs run once
task docs:screenshots                  # writes docs/assets/screenshots/*.png
task docs:screenshots -- --only grafana   # a subset
```

URLs and credentials are overridable (`SHOT_AIRFLOW_URL`, `SHOT_GRAFANA_URL`, ... ), e.g. to capture
the Kubernetes deployment behind `task k8s:port-forward` with `--prefix k8s-`.

## Gallery

### Airflow

![DAGs](../assets/screenshots/airflow-dags.png)
![Assets](../assets/screenshots/airflow-assets.png)
![Weather grid](../assets/screenshots/airflow-simple_weather_daily-grid.png)
![Orders grid](../assets/screenshots/airflow-normal_orders_daily-grid.png)
![Orders graph](../assets/screenshots/airflow-normal_orders_daily-graph.png)
![Sales report grid](../assets/screenshots/airflow-normal_sales_report-grid.png)
![Recipes upload graph](../assets/screenshots/airflow-complex_recipes_upload-graph.png)
![Recipes ingestion grid](../assets/screenshots/airflow-complex_recipes_ingestion-grid.png)
![Recipes ingestion graph](../assets/screenshots/airflow-complex_recipes_ingestion-graph.png)

### Celery (Flower)

![Flower workers](../assets/screenshots/flower-workers.png)
![Flower tasks](../assets/screenshots/flower-tasks.png)

### Observability

![Grafana](../assets/screenshots/grafana-dashboard.png)
![Prometheus targets](../assets/screenshots/prometheus-targets.png)
![Prometheus alerts](../assets/screenshots/prometheus-alerts.png)
![Rows per pipeline stage](../assets/screenshots/prometheus-pipeline-rows.png)
![Jaeger search](../assets/screenshots/jaeger-search.png)
![Jaeger trace](../assets/screenshots/jaeger-trace.png)

### Storage

![RustFS](../assets/screenshots/rustfs-buckets.png)
