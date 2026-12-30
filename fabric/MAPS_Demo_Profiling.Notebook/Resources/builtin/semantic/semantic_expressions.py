"""Spark expressions for the standard format rules, shared by Profiling and DQ.

Built-in functions only (no Python UDF), and safe with ANSI mode on or off.
"""

from __future__ import annotations

from typing import Any

from pyspark.sql import functions as F

from . import semantic_config as config

_TRIM_PATTERN = rf"^[{config.OUTER_WHITESPACE}]+|[{config.OUTER_WHITESPACE}]+\z"


def _full(body: str) -> str:
    # \z, not $: Java's $ also matches before a trailing line break.
    return rf"^(?:{body})\z"


def trim_value(column: Any) -> Any:
    """Same line-ending normalisation and boundary trim as the technical cleansing."""
    return F.regexp_replace(F.regexp_replace(column, r"\r\n?", "\n"), _TRIM_PATTERN, "")


def is_blank(column: Any) -> Any:
    """NULL or nothing left after trimming. Blank values are not format checked."""
    return column.isNull() | (trim_value(column) == "")


def is_standard(column: Any, semantic_type: str) -> Any:
    """Boolean column (never NULL): the value is already in the standard format."""
    if semantic_type == config.EMAIL:
        check = column.rlike(_full(config.EMAIL_PATTERN))
    elif semantic_type == config.PHONE:
        check = column.rlike(_full(config.PHONE_PATTERN))
    elif semantic_type == config.DATE_OF_BIRTH:
        # The shape guard comes first: parsing only sees yyyy-MM-dd shaped text,
        # and the parse rejects dates that do not exist on the calendar.
        check = F.when(
            column.rlike(_full(config.DATE_PATTERN)),
            F.try_to_timestamp(column, F.lit("yyyy-MM-dd")).isNotNull(),
        )
    else:
        raise ValueError(f"Unsupported semantic type: {semantic_type}")
    return F.coalesce(check, F.lit(False))


def cleanse_value(column: Any, semantic_type: str) -> Any:
    """Convert to the standard format when deterministic; otherwise only trim."""
    text = trim_value(column)
    if semantic_type == config.PHONE:
        digits = F.regexp_replace(text, config.PHONE_SEPARATORS, "")
        convertible = text.rlike(_full(config.PHONE_CONVERTIBLE_PATTERN)) & (
            F.length(digits) == config.PHONE_DIGIT_COUNT
        )
        formatted = F.regexp_replace(digits, r"^([0-9]{3})([0-9]{4})([0-9]{4})\z", "$1-$2-$3")
        return F.when(convertible, formatted).otherwise(text)
    if semantic_type == config.DATE_OF_BIRTH:
        separated = _full(config.DATE_SEPARATED_PATTERN)
        compact = _full(config.DATE_COMPACT_PATTERN)

        def part(separated_group: int, compact_group: int) -> Any:
            return F.when(
                text.rlike(separated), F.regexp_extract(text, separated, separated_group)
            ).when(text.rlike(compact), F.regexp_extract(text, compact, compact_group))

        candidate = F.concat_ws(
            "-", part(1, 1), F.lpad(part(3, 2), 2, "0"), F.lpad(part(4, 3), 2, "0")
        )
        shaped = text.rlike(separated) | text.rlike(compact)
        return F.when(shaped & is_standard(candidate, semantic_type), candidate).otherwise(text)
    if semantic_type == config.EMAIL:
        return text
    raise ValueError(f"Unsupported semantic type: {semantic_type}")


def evaluate(column: Any, semantic_type: str) -> dict[str, Any]:
    """Initial check, cleansed value and recheck with the same rule.

    ``initial_pass`` / ``recheck_pass`` are False for blank values; callers must
    exclude ``blank`` rows from format failures.
    """
    cleansed = cleanse_value(column, semantic_type)
    return {
        "blank": is_blank(column),
        "initial_pass": is_standard(column, semantic_type),
        "cleansed": cleansed,
        "recheck_pass": is_standard(cleansed, semantic_type),
    }
