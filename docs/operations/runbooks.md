# Runbooks

## scheduler-heartbeat-missing

**Alert** `AirflowSchedulerHeartbeatMissing` — no scheduler heartbeats for 5 minutes. No new tasks
are scheduled.

1. `docker compose ps airflow-scheduler` / `kubectl -n airflow get pods -l component=scheduler`.
2. Logs: look for metadata DB connection errors or OOM kills.
3. Restart the scheduler; if the DB is the cause, check `postgres` health and connection limits
   (PgBouncer in prod).

## dag-import-errors

**Alert** `AirflowDagImportErrors` — at least one DAG file fails to parse; its DAGs disappear.

1. Airflow UI banner or `airflow dags list-import-errors`.
2. Typical causes: a missing dependency in the image, a top-level import doing I/O, a syntax error.
3. Fix and redeploy; `task check:all` (DAG integrity test) catches this before merge.

## tasks-starving

**Alert** `AirflowTasksStarving` — tasks cannot be scheduled for lack of pool slots.

1. Admin → Pools: check `default_pool` usage.
2. Increase the pool size or lower `max_active_tis_per_dagrun` on the mapped tasks.

## celery-workers-down

**Alert** `CeleryNoWorkersOnline` — Flower sees no Celery workers; queued tasks will not run.

1. `docker compose ps airflow-worker` / `kubectl -n airflow get pods -l component=worker`.
2. Check Redis (`redis` / `airflow-redis`) reachability from workers.
3. Scale up: `task stack:scale -- 2` or check the KEDA `ScaledObject` in prod.

## celery-queue-backlog

**Alert** `CeleryQueueBacklog` — more than 20 queued tasks for 10 minutes.

1. Grafana → *Celery / broker*: is it a burst (mapped tasks) or sustained?
2. Scale workers (`task stack:scale -- 4`, KEDA max in prod) or raise `worker_concurrency`.
3. If tasks are stuck in `queued`, check the workers are consuming the `default` queue.

## task-failures

**Alert** `PipelineTaskFailures` — tasks of a DAG failed in the last 15 minutes.

1. Airflow UI → DAG → failed task → logs. Jaeger: search service `airflow`, tag `error=true`; the
   business span shows the exception.
2. `AirflowFailException` = bad input (no retries): fix the data or the partner file, then clear
   the task. Other exceptions were already retried with exponential backoff: check the dependency
   (API, S3, Postgres, Weaviate).
3. Tasks are idempotent, so **Clear** the failed task (or the run) once the cause is fixed.

## orders-rejected-ratio-high

**Alert** `OrdersRejectedRatioHigh` — more than 5% of partner order rows were rejected.

1. Inspect `s3://lake/quarantine/orders/<ds>/` — every row carries its rejection reasons.
2. If the partner changed the format, contact them; do not relax the rules silently.
3. After the partner re-delivers, clear `normal_orders_daily` for that date; the partition is
   replaced atomically and `normal_sales_report` is re-triggered through the asset.
