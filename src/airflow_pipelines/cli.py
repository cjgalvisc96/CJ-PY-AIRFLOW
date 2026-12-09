"""Small operator CLI, e.g. to simulate partner drops in dev environments.

airflow-pipelines seed-orders --ds 2026-12-09
airflow-pipelines seed-recipes --ds 2026-12-09
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from datetime import date

from airflow_pipelines.common.config import get_settings


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="airflow-pipelines")
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("seed-orders", "seed-recipes"):
        cmd = sub.add_parser(name)
        cmd.add_argument("--ds", default=date.today().isoformat(), help="partition date YYYY-MM-DD")
    args = parser.parse_args(argv)
    settings = get_settings()

    if args.command == "seed-orders":
        from airflow_pipelines.orders.pipeline import seed_landing

        keys = seed_landing(args.ds, settings.s3_conn_id, settings.landing_bucket)
    else:
        from airflow_pipelines.recipes.pipeline import upload_recipes

        keys = upload_recipes(args.ds, settings.s3_conn_id, settings.recipes_bucket)
    for key in keys:
        print(key)
    return 0
