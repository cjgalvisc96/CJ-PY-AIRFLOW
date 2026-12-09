#!/usr/bin/env bash
# Create buckets and simulate the upstream producers for "today" and "yesterday":
#   * partner order drop (normal_orders_daily processes data_interval_start = yesterday)
#   * recipe uploads (complex_recipes_ingestion falls back to the run's ds = today)
echo "== Preparing S3 buckets and sample data =="
python - <<'PY'
import time, boto3
s3 = boto3.client("s3", endpoint_url="http://s3:9000", aws_access_key_id="pipelines",
                  aws_secret_access_key="pipelines123", region_name="us-east-1")
for _ in range(60):
    try:
        existing = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
        break
    except Exception as exc:  # S3 replica still starting
        print(f"waiting for s3: {exc}"); time.sleep(2)
for bucket in ("landing", "lake", "recipes"):
    if bucket not in existing:
        s3.create_bucket(Bucket=bucket)
PY
TODAY=$(date -u +%F)
YESTERDAY=$(date -u -d yesterday +%F)
python -m airflow_pipelines seed-orders --ds "${YESTERDAY}"
python -m airflow_pipelines seed-recipes --ds "${TODAY}"
