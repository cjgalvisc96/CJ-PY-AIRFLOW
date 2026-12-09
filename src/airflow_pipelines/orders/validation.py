"""Pure, dependency-free validation of raw order records (easy to unit-test)."""

from __future__ import annotations

import csv
import io
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any

REQUIRED_COLUMNS = (
    "order_id",
    "customer_id",
    "order_ts",
    "status",
    "currency",
    "amount",
    "country",
)
ALLOWED_STATUSES = frozenset({"placed", "paid", "shipped", "delivered", "cancelled", "returned"})
ALLOWED_CURRENCIES = frozenset({"USD", "EUR", "GBP", "MXN", "BRL"})


@dataclass
class ValidationResult:
    valid: list[dict[str, Any]] = field(default_factory=list)
    invalid: list[dict[str, Any]] = field(default_factory=list)

    @property
    def total(self) -> int:
        return len(self.valid) + len(self.invalid)


def parse_csv(text: str) -> list[dict[str, str]]:
    reader = csv.DictReader(io.StringIO(text))
    missing = [c for c in REQUIRED_COLUMNS if c not in (reader.fieldnames or [])]
    if missing:
        raise ValueError(f"Order file is missing required columns: {missing}")
    return list(reader)


def validate_record(raw: dict[str, str], ds: str) -> tuple[dict[str, Any] | None, list[str]]:
    """Return ``(clean_record, [])`` or ``(None, [reasons...])``."""
    errors: list[str] = []
    for column in REQUIRED_COLUMNS:
        if not (raw.get(column) or "").strip():
            errors.append(f"missing {column}")
    if errors:
        return None, errors

    try:
        order_ts = datetime.fromisoformat(raw["order_ts"].strip())
    except ValueError:
        errors.append("invalid order_ts")
        order_ts = None
    if order_ts is not None and order_ts.date().isoformat() != ds:
        errors.append(f"order_ts outside partition {ds}")

    try:
        amount = Decimal(raw["amount"].strip())
        if amount <= 0:
            errors.append("amount must be positive")
    except InvalidOperation:
        errors.append("invalid amount")
        amount = None

    status = raw["status"].strip().lower()
    if status not in ALLOWED_STATUSES:
        errors.append(f"unknown status {status!r}")

    currency = raw["currency"].strip().upper()
    if currency not in ALLOWED_CURRENCIES:
        errors.append(f"unsupported currency {currency!r}")

    if errors or order_ts is None or amount is None:
        return None, errors

    return (
        {
            "order_id": raw["order_id"].strip(),
            "customer_id": raw["customer_id"].strip(),
            "order_ts": order_ts.isoformat(),
            "order_date": ds,
            "status": status,
            "currency": currency,
            "amount": str(amount),
            "country": raw["country"].strip().upper(),
        },
        [],
    )


def validate_batch(rows: list[dict[str, str]], ds: str) -> ValidationResult:
    result = ValidationResult()
    seen: set[str] = set()
    for row in rows:
        clean, errors = validate_record(row, ds)
        if clean is not None and clean["order_id"] in seen:
            clean, errors = None, ["duplicate order_id"]
        if clean is None:
            result.invalid.append({"record": row, "errors": errors})
        else:
            seen.add(clean["order_id"])
            result.valid.append(clean)
    return result


def summarize(stats: list[dict[str, Any]], max_invalid_ratio: float) -> dict[str, Any]:
    total = sum(s["valid"] + s["invalid"] for s in stats)
    invalid = sum(s["invalid"] for s in stats)
    ratio = (invalid / total) if total else 1.0
    return {
        "files": len(stats),
        "total": total,
        "valid": total - invalid,
        "invalid": invalid,
        "invalid_ratio": round(ratio, 4),
        "max_invalid_ratio": max_invalid_ratio,
        "healthy": total > 0 and ratio <= max_invalid_ratio,
        "valid_keys": [s["valid_key"] for s in stats if s["valid"]],
    }
