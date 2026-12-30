"""Self-contained callable builders for Spark Python worker tasks."""

from __future__ import annotations

from typing import Any, Callable


def build_dq_worker_functions(
    rule_ids: set[str],
) -> tuple[Callable[[Any], Any], Callable[[Any, str | None], list[str]]]:
    """Build nested worker callables that cloudpickle can ship by value.

    The returned functions import no MAPS modules on executors. This matters in
    Fabric, where Notebook Built-in Resource paths are configured on the driver
    and are not guaranteed to exist in Python worker processes.
    """
    active_rule_ids = frozenset(rule_ids)

    def cleanse_for_worker(value: Any) -> Any:
        import re

        if value is None or not isinstance(value, str):
            return value
        text = value.replace("\r\n", "\n").replace("\r", "\n")
        whitespace = r"\u0009-\u000d\u0020\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000\ufeff"
        return re.sub(rf"^[{whitespace}]+|[{whitespace}]+$", "", text)

    def issues_for_worker(value: Any, inferred: str | None) -> list[str]:
        import re
        from datetime import datetime
        from decimal import Decimal, InvalidOperation

        if value is None:
            return []
        text = str(value)
        issues: list[str] = []
        if "\ufffd" in text and "DQ_REPLACEMENT_CHARACTER" in active_rule_ids:
            issues.append("DQ_REPLACEMENT_CHARACTER")
        if (
            re.search(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]", text)
            and "DQ_UNEXPECTED_CONTROL_CHARACTER" in active_rule_ids
        ):
            issues.append("DQ_UNEXPECTED_CONTROL_CHARACTER")
        if (
            inferred in {"BOOLEAN", "TIMESTAMP", "DATE", "INTEGER", "DECIMAL"}
            and "DQ_INFERRED_TYPE_FORMAT" in active_rule_ids
        ):
            candidate = text.strip()
            valid = True
            try:
                if candidate and inferred == "BOOLEAN":
                    valid = candidate.casefold() in {
                        "true", "t", "yes", "y", "false", "f", "no", "n"
                    }
                elif candidate and inferred == "INTEGER":
                    valid = (
                        bool(re.fullmatch(r"[+-]?\d+", candidate))
                        and -(2**63) <= int(candidate) <= 2**63 - 1
                    )
                elif candidate and inferred == "DECIMAL":
                    valid = bool(
                        re.fullmatch(r"[+-]?(?:\d+(?:\.\d+)?|\.\d+)", candidate)
                    )
                    if valid:
                        parsed = Decimal(candidate)
                        valid = parsed.is_finite() and len(parsed.as_tuple().digits) <= 38
                elif candidate and inferred == "DATE":
                    valid = False
                    for date_format in ("%Y-%m-%d", "%Y/%m/%d", "%Y.%m.%d", "%Y%m%d"):
                        try:
                            datetime.strptime(candidate, date_format)
                            valid = True
                            break
                        except ValueError:
                            pass
                elif candidate and inferred == "TIMESTAMP":
                    valid = bool(
                        re.fullmatch(
                            r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}"
                            r"(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})?$",
                            candidate,
                        )
                    )
                    if valid:
                        datetime.fromisoformat(
                            candidate[:-1] + "+00:00"
                            if candidate.endswith("Z")
                            else candidate
                        )
            except (ValueError, InvalidOperation, OverflowError):
                valid = False
            if candidate and not valid:
                issues.append("DQ_INFERRED_TYPE_FORMAT")
        return issues

    return cleanse_for_worker, issues_for_worker
