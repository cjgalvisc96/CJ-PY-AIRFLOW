"""Capture documentation screenshots of every UI of the running stack with Playwright.

Usage (stack up and DAGs run at least once):
    task docs:screenshots                      # docker compose ports
    task docs:screenshots -- --prefix k8s-     # k8s port-forward, with SHOT_*_URL overrides

Each shot is independent: a failing page is reported and the rest are still captured.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import Page, sync_playwright

OUT_DIR = Path(__file__).resolve().parents[1] / "docs" / "assets" / "screenshots"
DAGS = [
    "simple_weather_daily",
    "normal_orders_daily",
    "normal_sales_report",
    "complex_recipes_upload",
    "complex_recipes_ingestion",
]


@dataclass(frozen=True)
class Urls:
    airflow: str = os.getenv("SHOT_AIRFLOW_URL", "http://localhost:8080")
    flower: str = os.getenv("SHOT_FLOWER_URL", "http://localhost:5555")
    grafana: str = os.getenv("SHOT_GRAFANA_URL", "http://localhost:3000")
    prometheus: str = os.getenv("SHOT_PROMETHEUS_URL", "http://localhost:9090")
    jaeger: str = os.getenv("SHOT_JAEGER_URL", "http://localhost:16686")
    rustfs: str = os.getenv("SHOT_RUSTFS_URL", "http://localhost:9001")


def airflow_login(page: Page, urls: Urls) -> None:
    page.goto(f"{urls.airflow}/auth/login/")
    page.fill("input[name=username]", os.getenv("SHOT_AIRFLOW_USER", "airflow"))
    page.fill("input[name=password]", os.getenv("SHOT_AIRFLOW_PASSWORD", "airflow"))
    page.keyboard.press("Enter")
    page.wait_for_url(re.compile(r"^(?!.*/auth/login).*$"), timeout=30_000)


def settle(page: Page, ms: int = 2500) -> None:
    try:  # UIs that poll (Prometheus, Flower) never reach networkidle
        page.wait_for_load_state("networkidle", timeout=8_000)
    except PlaywrightError:
        page.wait_for_load_state("load")
    page.wait_for_timeout(ms)


def dag_view(dag_id: str, view: str) -> Callable[[Page, Urls], None]:
    def go(page: Page, urls: Urls) -> None:
        page.goto(f"{urls.airflow}/dags/{dag_id}")
        settle(page, 1500)
        page.get_by_role("button", name=re.compile(f"^Show {view}", re.I)).first.click()
        settle(page)

    return go


def visit(path_template: str, attr: str, wait_ms: int = 2500) -> Callable[[Page, Urls], None]:
    def go(page: Page, urls: Urls) -> None:
        page.goto(f"{getattr(urls, attr)}{path_template}")
        settle(page, wait_ms)

    return go


def grafana(page: Page, urls: Urls) -> None:
    page.goto(f"{urls.grafana}/d/airflow-pipelines?orgId=1&from=now-6h&to=now&kiosk")
    settle(page, 6000)


def jaeger(page: Page, urls: Urls) -> None:
    page.goto(f"{urls.jaeger}/search?service=airflow&limit=20&lookback=6h")
    settle(page, 3000)


def jaeger_trace(page: Page, urls: Urls) -> None:
    """Open the richest successful recent trace (DAG run → task → business spans)."""
    end = datetime.now(UTC)
    response = page.request.get(
        f"{urls.jaeger}/api/v3/traces",
        params={
            "query.service_name": "airflow",
            "query.search_depth": "50",
            "query.start_time_min": (end - timedelta(hours=6)).isoformat().replace("+00:00", "Z"),
            "query.start_time_max": end.isoformat().replace("+00:00", "Z"),
        },
    )
    spans = [
        span
        for resource in response.json()["result"]["resourceSpans"]
        for scope in resource["scopeSpans"]
        for span in scope["spans"]
    ]
    by_trace: dict[str, list[dict]] = {}
    for span in spans:
        by_trace.setdefault(span["traceId"], []).append(span)
    healthy = {
        trace_id: items
        for trace_id, items in by_trace.items()
        if not any(item.get("status", {}).get("code") in (2, "STATUS_CODE_ERROR") for item in items)
    }
    trace_id = max(healthy or by_trace, key=lambda t: len(by_trace[t]))
    page.goto(f"{urls.jaeger}/trace/{trace_id}")
    settle(page, 3000)


def rustfs(page: Page, urls: Urls) -> None:
    page.goto(f"{urls.rustfs}/")
    settle(page, 1500)
    if page.locator("input[type=password]").count():
        page.locator("input").first.fill(os.getenv("SHOT_S3_USER", "pipelines"))
        page.fill("input[type=password]", os.getenv("SHOT_S3_PASSWORD", "pipelines123"))
        page.keyboard.press("Enter")
    settle(page, 3000)


SHOTS: list[tuple[str, Callable[[Page, Urls], None]]] = [
    ("airflow-dags", visit("/dags", "airflow")),
    ("airflow-assets", visit("/assets", "airflow")),
    *[(f"airflow-{dag}-grid", dag_view(dag, "Grid")) for dag in DAGS],
    *[(f"airflow-{dag}-graph", dag_view(dag, "Graph")) for dag in DAGS],
    ("flower-workers", visit("/workers", "flower")),
    ("flower-tasks", visit("/tasks", "flower")),
    ("grafana-dashboard", grafana),
    ("prometheus-targets", visit("/targets", "prometheus")),
    ("prometheus-alerts", visit("/alerts", "prometheus")),
    (
        "prometheus-pipeline-rows",
        visit(
            "/query?g0.expr=sum+by+(pipeline,stage)(pipeline_rows_total)&g0.tab=table",
            "prometheus",
        ),
    ),
    ("jaeger-search", jaeger),
    ("jaeger-trace", jaeger_trace),
    ("rustfs-buckets", rustfs),
]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prefix", default="", help="file name prefix, e.g. k8s-")
    parser.add_argument("--only", default="", help="regex filtering shot names")
    args = parser.parse_args(argv)

    urls = Urls()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    failures: list[str] = []
    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        viewport = {"width": 1600, "height": 1000}
        context = browser.new_context(viewport=viewport, color_scheme="light")
        page = context.new_page()
        airflow_login(page, urls)
        for name, shoot in SHOTS:
            if args.only and not re.search(args.only, name):
                continue
            target = OUT_DIR / f"{args.prefix}{name}.png"
            try:
                shoot(page, urls)
                page.screenshot(path=str(target), full_page=False)
                print(f"ok    {target.relative_to(OUT_DIR.parents[2])}")
            except Exception as exc:  # report and continue with the remaining UIs
                failures.append(name)
                print(f"FAIL  {name}: {exc}", file=sys.stderr)
        browser.close()
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
