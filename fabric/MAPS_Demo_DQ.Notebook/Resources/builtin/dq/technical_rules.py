"""Pure-Python technical DQ selectors, cleansing, and format checks."""

from __future__ import annotations

import re
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any


SUPPORTED_TYPES = {"BOOLEAN", "TIMESTAMP", "DATE", "INTEGER", "DECIMAL"}
_OUTER_WHITESPACE = "\\u0009-\\u000d\\u0020\\u00a0\\u1680\\u2000-\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000\\ufeff"
_INTEGER = re.compile(r"^[+-]?\d+$")
_DECIMAL = re.compile(r"^[+-]?(?:\d+(?:\.\d+)?|\.\d+)$")
_DATE_FORMATS = ("%Y-%m-%d", "%Y/%m/%d", "%Y.%m.%d", "%Y%m%d")
_TIMESTAMP = re.compile(
    r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})?$"
)
_CONTROL = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")


def select_rule_targets(
    schema_columns: list[dict[str, Any]],
    inference_rows: list[dict[str, Any]],
    allowed_types: set[str] | None = None,
    allowed_statuses: set[str] | None = None,
) -> dict[str, str]:
    """Map schema column names to confirmed inferred types; never infer from names."""
    allowed_types = allowed_types or SUPPORTED_TYPES
    allowed_statuses = allowed_statuses or {"SUCCESS"}
    inferred: dict[str, str] = {}
    seen_inference_names: set[str] = set()
    for row in inference_rows:
        name = row.get("column_name")
        if not name:
            continue
        if name in seen_inference_names:
            raise ValueError(f"Type Inference contains duplicate columns: {name}")
        seen_inference_names.add(name)
        if row.get("inference_status") not in allowed_statuses:
            continue
        dtype = str(row.get("inferred_data_type", "UNKNOWN")).upper()
        if dtype in allowed_types and dtype in SUPPORTED_TYPES:
            inferred[name] = dtype
    schema_names = [str(column["column_name"]) for column in schema_columns]
    duplicates = {name.casefold() for name in schema_names if sum(n.casefold() == name.casefold() for n in schema_names) > 1}
    if duplicates:
        raise ValueError(f"Schema Definition contains duplicate columns: {sorted(duplicates)}")
    return {name: inferred[name] for name in schema_names if name in inferred}


def cleanse_text(value: Any) -> Any:
    """Normalize line endings and trim boundary whitespace, preserving inner newlines."""
    if value is None or not isinstance(value, str):
        return value
    text = value.replace("\r\n", "\n").replace("\r", "\n")
    return re.sub(rf"^[{_OUTER_WHITESPACE}]+|[{_OUTER_WHITESPACE}]+$", "", text)


def technical_issues(value: Any, inferred_type: str | None) -> list[str]:
    """Return warning codes without rejecting or coercing the source value."""
    if value is None:
        return []
    text = str(value)
    issues: list[str] = []
    if "\ufffd" in text:
        issues.append("DQ_REPLACEMENT_CHARACTER")
    if _CONTROL.search(text):
        issues.append("DQ_UNEXPECTED_CONTROL_CHARACTER")
    if inferred_type and inferred_type in SUPPORTED_TYPES:
        candidate = text.strip()
        if candidate and not _matches_type(candidate, inferred_type):
            issues.append("DQ_INFERRED_TYPE_FORMAT")
    return issues


def _matches_type(value: str, inferred_type: str) -> bool:
    try:
        if inferred_type == "BOOLEAN":
            return value.casefold() in {"true", "t", "yes", "y", "false", "f", "no", "n"}
        if inferred_type == "INTEGER":
            return bool(_INTEGER.fullmatch(value)) and -(2**63) <= int(value) <= 2**63 - 1
        if inferred_type == "DECIMAL":
            if not _DECIMAL.fullmatch(value):
                return False
            number = Decimal(value)
            return number.is_finite() and len(number.as_tuple().digits) <= 38
        if inferred_type == "DATE":
            for date_format in _DATE_FORMATS:
                try:
                    datetime.strptime(value, date_format)
                    return True
                except ValueError:
                    pass
            return False
        if inferred_type == "TIMESTAMP":
            if not _TIMESTAMP.fullmatch(value):
                return False
            datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
            return True
    except (ValueError, InvalidOperation, OverflowError):
        return False
    return True
