"""Currency conversion using daily ECB reference rates (https://frankfurter.dev)."""

from __future__ import annotations

from decimal import ROUND_HALF_UP, Decimal
from typing import Any

from airflow_pipelines.common.observability import traced

BASE_CURRENCY = "USD"


@traced("orders.fetch_fx_rates")
def fetch_fx_rates(ds: str, http_conn_id: str, symbols: frozenset[str]) -> dict[str, float]:
    """Rates are *units of currency per 1 USD* for the given business date."""
    from airflow.providers.http.hooks.http import HttpHook

    wanted = sorted(symbols - {BASE_CURRENCY})
    response = HttpHook(method="GET", http_conn_id=http_conn_id).run(
        endpoint=f"v1/{ds}", data={"base": BASE_CURRENCY, "symbols": ",".join(wanted)}
    )
    return parse_rates(response.json(), wanted)


def parse_rates(payload: dict[str, Any], wanted: list[str]) -> dict[str, float]:
    rates = payload.get("rates") or {}
    missing = [c for c in wanted if c not in rates]
    if missing:
        raise ValueError(f"FX API response misses rates for {missing}")
    return {BASE_CURRENCY: 1.0, **{c: float(rates[c]) for c in wanted}}


def to_usd(amount: str | Decimal, currency: str, rates: dict[str, float]) -> str:
    if currency not in rates:
        raise KeyError(f"No FX rate for {currency}")
    value = Decimal(str(amount)) / Decimal(str(rates[currency]))
    return str(value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
