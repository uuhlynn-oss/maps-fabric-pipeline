"""Deterministic, sample-based type inference rules.

The module intentionally has no Spark dependency so its rules can be unit-tested
locally and reused by the Fabric orchestration layer.
"""

from __future__ import annotations

import re
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable

from . import inference_config as config


def _normalize_values(values: Iterable[Any]) -> list[str]:
    normalized: list[str] = []
    for value in values:
        if value is None:
            continue
        text = str(value).strip()
        if text:
            normalized.append(text)
    return normalized


def _all_match(values: list[str], predicate) -> bool:
    return bool(values) and all(predicate(value) for value in values)


def _is_boolean(value: str) -> bool:
    normalized = value.casefold()
    return (
        normalized in config.BOOLEAN_TRUE_VALUES
        or normalized in config.BOOLEAN_FALSE_VALUES
    )


def _is_timestamp(value: str) -> bool:
    if not re.fullmatch(config.TIMESTAMP_PATTERN, value):
        return False
    candidate = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        datetime.fromisoformat(candidate)
        return True
    except ValueError:
        return False


def _is_date(value: str) -> bool:
    for pattern, date_format in config.DATE_PATTERNS:
        if re.fullmatch(pattern, value):
            try:
                datetime.strptime(value, date_format)
                return True
            except ValueError:
                return False
    return False


def _has_leading_zero(value: str) -> bool:
    return re.match(config.LEADING_ZERO_PATTERN, value) is not None


def _is_integer_syntax(value: str) -> bool:
    return re.fullmatch(config.INTEGER_PATTERN, value) is not None


def _parse_decimal(value: str) -> Decimal | None:
    if not re.fullmatch(config.DECIMAL_PATTERN, value):
        return None
    try:
        parsed = Decimal(value)
    except InvalidOperation:
        return None
    return parsed if parsed.is_finite() else None


def _decimal_fits_precision(values: list[Decimal]) -> bool:
    max_integer_digits = 0
    max_scale = 0
    max_digit_count = 1

    for value in values:
        sign, digits, exponent = value.as_tuple()
        max_digit_count = max(max_digit_count, len(digits))
        scale = max(0, -exponent)
        max_scale = max(max_scale, scale)
        integer_digits = max(0, value.adjusted() + 1) if value else 1
        max_integer_digits = max(max_integer_digits, integer_digits)

    required_precision = max(
        max_integer_digits + max_scale,
        max_digit_count,
        max_scale,
        1,
    )
    return (
        required_precision <= config.DECIMAL_MAX_PRECISION
        and max_scale <= config.DECIMAL_MAX_PRECISION
    )


def _result(
    inferred_data_type: str,
    inference_status: str,
    inference_reason: str,
    sample_count: int,
) -> dict[str, Any]:
    return {
        "inferred_data_type": inferred_data_type,
        "inference_status": inference_status,
        "inference_method": config.INFERENCE_METHOD,
        "inference_reason": inference_reason,
        "sample_count": sample_count,
    }


def infer_data_type(values: Iterable[Any]) -> dict[str, Any]:
    """Infer one column's representative type from its sampled values.

    NULL and blank values are ignored. A candidate type is accepted only when
    every remaining sample value can be interpreted consistently.
    """
    samples = _normalize_values(values)
    sample_count = len(samples)

    if not samples:
        return _result("UNKNOWN", "NO_DATA", "NO_VALID_SAMPLE", 0)

    if _all_match(samples, _is_boolean):
        return _result("BOOLEAN", "SUCCESS", "ALL_BOOLEAN", sample_count)

    if _all_match(samples, _is_timestamp):
        return _result("TIMESTAMP", "SUCCESS", "ALL_TIMESTAMP", sample_count)

    if _all_match(samples, _is_date):
        return _result("DATE", "SUCCESS", "ALL_DATE", sample_count)

    if any(_has_leading_zero(value) for value in samples):
        return _result("STRING", "SUCCESS", "LEADING_ZERO", sample_count)

    if _all_match(samples, _is_integer_syntax):
        integers = [int(value) for value in samples]
        if all(config.INTEGER_MIN <= value <= config.INTEGER_MAX for value in integers):
            return _result("INTEGER", "SUCCESS", "ALL_INTEGER", sample_count)

    decimals = [_parse_decimal(value) for value in samples]
    if all(value is not None for value in decimals):
        parsed_decimals = [value for value in decimals if value is not None]
        if _decimal_fits_precision(parsed_decimals):
            if all(_is_integer_syntax(value) for value in samples):
                # Integer strings outside the signed 64-bit range are represented
                # as DECIMAL when their precision fits Spark DecimalType.
                return _result("DECIMAL", "SUCCESS", "ALL_DECIMAL", sample_count)
            return _result("DECIMAL", "SUCCESS", "ALL_DECIMAL", sample_count)
        return _result("STRING", "SUCCESS", "OUT_OF_RANGE", sample_count)

    # If at least one value is recognizable by a supported parser but not all
    # values share one representation, report a mixed sample rather than silently
    # coercing the column to a narrower type.
    candidate_predicates = (
        _is_boolean,
        _is_timestamp,
        _is_date,
        _is_integer_syntax,
        lambda value: _parse_decimal(value) is not None,
    )
    partial_match = any(
        0 < sum(1 for value in samples if predicate(value)) < sample_count
        for predicate in candidate_predicates
    )
    reason = "MIXED_TYPE" if partial_match else "INVALID_FORMAT"
    return _result("STRING", "SUCCESS", reason, sample_count)
