"""Idempotently create the S3 buckets used by the pipelines (run by airflow-init)."""

import os
import time

import boto3
from botocore.exceptions import ClientError, EndpointConnectionError

s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["S3_ENDPOINT_URL"],
    aws_access_key_id=os.environ.get("S3_ACCESS_KEY", "pipelines"),
    aws_secret_access_key=os.environ.get("S3_SECRET_KEY", "pipelines123"),
    region_name="us-east-1",
)

for _attempt in range(30):
    try:
        existing = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
        break
    except (EndpointConnectionError, ClientError) as exc:
        print(f"S3 not ready yet ({exc}); retrying...")
        time.sleep(2)
else:
    raise SystemExit("S3 endpoint never became ready")

for bucket in filter(None, os.environ.get("S3_BUCKETS", "").split(",")):
    if bucket not in existing:
        s3.create_bucket(Bucket=bucket)
        print(f"created bucket {bucket}")
    else:
        print(f"bucket {bucket} already exists")
