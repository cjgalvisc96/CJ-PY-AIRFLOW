"""Orchestration-facing steps of the orders pipeline.

Data layout (S3 / MinIO)::

    landing/orders/<ds>/orders_*.csv     raw partner drops (+ _SUCCESS marker when complete)
    lake/staging/orders/<ds>/*.json      validated records, one file per landing file
    lake/quarantine/orders/<ds>/*.json   rejected records + reasons (for the data provider)
    lake/curated/orders/<ds>/orders.json FX-enriched records ready for the warehouse

Warehouse (Postgres): ``fact_orders`` (partitioned logically by ``order_date``) and
``daily_sales_kpis`` (built by the downstream, asset-scheduled report DAG).
"""

from __future__ import annotations

import json
import posixpath
import random
from datetime import datetime, timedelta
from typing import Any

from airflow_pipelines.common.observability import record_rows, traced
from airflow_pipelines.orders.fx import to_usd
from airflow_pipelines.orders.validation import (
    ALLOWED_STATUSES,
    REQUIRED_COLUMNS,
    parse_csv,
    validate_batch,
)

PIPELINE = "orders"
LANDING_PREFIX = "orders/{ds}/"
SUCCESS_MARKER = "orders/{ds}/_SUCCESS"

CREATE_TABLES_SQL = """
CREATE TABLE IF NOT EXISTS fact_orders (
    order_id     TEXT PRIMARY KEY,
    customer_id  TEXT          NOT NULL,
    order_ts     TIMESTAMPTZ   NOT NULL,
    order_date   DATE          NOT NULL,
    status       TEXT          NOT NULL,
    country      CHAR(2)       NOT NULL,
    currency     CHAR(3)       NOT NULL,
    amount       NUMERIC(12,2) NOT NULL,
    amount_usd   NUMERIC(12,2) NOT NULL,
    fx_rate      NUMERIC(14,6) NOT NULL,
    loaded_at    TIMESTAMPTZ   NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_fact_orders_order_date ON fact_orders (order_date);
CREATE TABLE IF NOT EXISTS daily_sales_kpis (
    order_date        DATE    NOT NULL,
    country           CHAR(2) NOT NULL,
    orders            INTEGER NOT NULL,
    customers         INTEGER NOT NULL,
    gross_revenue_usd NUMERIC(14,2) NOT NULL,
    net_revenue_usd   NUMERIC(14,2) NOT NULL,
    avg_order_usd     NUMERIC(12,2) NOT NULL,
    cancel_rate       NUMERIC(5,4)  NOT NULL,
    PRIMARY KEY (order_date, country)
);
"""

# Rebuilds one day of KPIs. Idempotent: delete + insert, executed in one transaction.
# (Two statements, because psycopg3 forbids several commands in one parameterized query.)
DAILY_KPIS_SQL = [
    "DELETE FROM daily_sales_kpis WHERE order_date = %(ds)s",
    """
INSERT INTO daily_sales_kpis
SELECT order_date,
       country,
       COUNT(*)                                                             AS orders,
       COUNT(DISTINCT customer_id)                                          AS customers,
       SUM(amount_usd)                                                      AS gross_revenue_usd,
       COALESCE(SUM(amount_usd) FILTER (WHERE status NOT IN ('cancelled','returned')), 0)
                                                                            AS net_revenue_usd,
       ROUND(AVG(amount_usd), 2)                                            AS avg_order_usd,
       ROUND(AVG(CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END), 4)       AS cancel_rate
FROM fact_orders
WHERE order_date = %(ds)s
GROUP BY order_date, country
""",
]


FACT_COLUMNS = (
    "order_id",
    "customer_id",
    "order_ts",
    "order_date",
    "status",
    "country",
    "currency",
    "amount",
    "amount_usd",
    "fx_rate",
)


def _s3(conn_id: str):
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    return S3Hook(aws_conn_id=conn_id)


def list_order_files(ds: str, conn_id: str, bucket: str) -> list[str]:
    keys = _s3(conn_id).list_keys(bucket_name=bucket, prefix=LANDING_PREFIX.format(ds=ds)) or []
    files = sorted(k for k in keys if k.endswith(".csv"))
    if not files:
        raise FileNotFoundError(
            f"No order files under s3://{bucket}/{LANDING_PREFIX.format(ds=ds)}"
        )
    return files


def _write_json(hook, data: Any, key: str, bucket: str) -> None:
    hook.load_string(json.dumps(data), key=key, bucket_name=bucket, replace=True)


def _read_json(hook, key: str, bucket: str) -> Any:
    return json.loads(hook.read_key(key=key, bucket_name=bucket))


@traced("orders.validate_file")
def validate_file(
    key: str, ds: str, conn_id: str, landing_bucket: str, lake_bucket: str
) -> dict[str, Any]:
    """Validate one landing file; split it into staging (valid) and quarantine (invalid)."""
    hook = _s3(conn_id)
    result = validate_batch(parse_csv(hook.read_key(key=key, bucket_name=landing_bucket)), ds)
    name = posixpath.splitext(posixpath.basename(key))[0]
    valid_key = f"staging/orders/{ds}/{name}.json"
    invalid_key = f"quarantine/orders/{ds}/{name}.json"
    _write_json(hook, result.valid, valid_key, lake_bucket)
    if result.invalid:
        _write_json(hook, result.invalid, invalid_key, lake_bucket)
    record_rows(PIPELINE, "validated", len(result.valid), file=name)
    record_rows(PIPELINE, "rejected", len(result.invalid), file=name)
    return {
        "key": key,
        "valid": len(result.valid),
        "invalid": len(result.invalid),
        "valid_key": valid_key,
        "invalid_key": invalid_key if result.invalid else None,
    }


@traced("orders.enrich")
def enrich_with_fx(
    valid_keys: list[str], rates: dict[str, float], ds: str, conn_id: str, lake_bucket: str
) -> dict[str, Any]:
    hook = _s3(conn_id)
    curated = []
    for key in valid_keys:
        for record in _read_json(hook, key, lake_bucket):
            curated.append(
                {
                    **record,
                    "amount_usd": to_usd(record["amount"], record["currency"], rates),
                    "fx_rate": rates[record["currency"]],
                }
            )
    curated_key = f"curated/orders/{ds}/orders.json"
    _write_json(hook, curated, curated_key, lake_bucket)
    record_rows(PIPELINE, "curated", len(curated))
    return {"key": curated_key, "rows": len(curated)}


@traced("orders.load_warehouse")
def load_partition(
    curated_key: str, ds: str, s3_conn_id: str, lake_bucket: str, postgres_conn_id: str
) -> int:
    """Replace the ``order_date = ds`` partition atomically (safe to re-run / backfill)."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    records = _read_json(_s3(s3_conn_id), curated_key, lake_bucket)
    rows = [tuple(r[c] for c in FACT_COLUMNS) for r in records]
    placeholders = ", ".join(["%s"] * len(FACT_COLUMNS))
    insert_sql = (
        f"INSERT INTO fact_orders ({', '.join(FACT_COLUMNS)}) VALUES ({placeholders}) "
        "ON CONFLICT (order_id) DO UPDATE SET "
        + ", ".join(f"{c} = EXCLUDED.{c}" for c in FACT_COLUMNS if c != "order_id")
        + ", loaded_at = now()"
    )
    conn: Any = PostgresHook(postgres_conn_id=postgres_conn_id).get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM fact_orders WHERE order_date = %s", (ds,))
            if rows:
                cur.executemany(insert_sql, rows)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    record_rows(PIPELINE, "loaded", len(rows))
    return len(rows)


# --------------------------------------------------------------------------- dev tooling
def generate_orders_csv(
    ds: str, n: int = 200, invalid_ratio: float = 0.02, seed: int | str | None = None
) -> str:
    """Synthetic partner file (used by Whirl / docker compose to simulate the partner drop)."""
    rng = random.Random(seed if seed is not None else ds)
    day = datetime.fromisoformat(ds)
    countries = ["US", "CO", "NL", "MX", "BR", "GB"]
    currency_for = {"US": "USD", "CO": "USD", "NL": "EUR", "MX": "MXN", "BR": "BRL", "GB": "GBP"}
    statuses = sorted(ALLOWED_STATUSES)
    lines = [",".join(REQUIRED_COLUMNS)]
    for i in range(n):
        country = rng.choice(countries)
        row = {
            "order_id": f"{ds.replace('-', '')}-{i:06d}",
            "customer_id": f"C{rng.randint(1, n // 2 + 1):05d}",
            "order_ts": (day + timedelta(seconds=rng.randint(0, 86_399))).isoformat(),
            "status": rng.choice(statuses),
            "currency": currency_for[country],
            "amount": f"{rng.uniform(5, 500):.2f}",
            "country": country,
        }
        if rng.random() < invalid_ratio:
            row["amount"] = "-1"
        lines.append(",".join(row[c] for c in REQUIRED_COLUMNS))
    return "\n".join(lines) + "\n"


def seed_landing(
    ds: str, conn_id: str, bucket: str, files: int = 2, rows_per_file: int = 200
) -> list[str]:
    """Upload synthetic partner files + ``_SUCCESS`` marker for ``ds``."""
    hook = _s3(conn_id)
    keys = []
    for i in range(files):
        key = f"{LANDING_PREFIX.format(ds=ds)}orders_{i:02d}.csv"
        csv_text = generate_orders_csv(ds, n=rows_per_file, seed=f"{ds}-{i}")
        # Make order ids unique across files.
        csv_text = csv_text.replace(f"{ds.replace('-', '')}-", f"{ds.replace('-', '')}{i:02d}-")
        hook.load_string(csv_text, key=key, bucket_name=bucket, replace=True)
        keys.append(key)
    hook.load_string("", key=SUCCESS_MARKER.format(ds=ds), bucket_name=bucket, replace=True)
    return keys
