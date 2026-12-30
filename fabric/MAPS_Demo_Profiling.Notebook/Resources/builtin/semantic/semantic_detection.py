"""Pure-Python semantic type detection and value checks (no Spark dependency).

The physical data type is inferred elsewhere and is never changed by this module.
Detection results never contain source values.
"""

from __future__ import annotations

import json
import re
from datetime import date
from typing import Any, Iterable

from . import semantic_config as config

_TRIM = re.compile(rf"^[{config.OUTER_WHITESPACE}]+|[{config.OUTER_WHITESPACE}]+\Z")
_PHONE_LIKE = re.compile(r"\+?[0-9]+(?:[ \t.\-()]+[0-9]+)*")


def trim_value(value: str) -> str:
    return _TRIM.sub("", value.replace("\r\n", "\n").replace("\r", "\n"))


def _is_real_date(text: str) -> bool:
    if not re.fullmatch(config.DATE_PATTERN, text):
        return False
    try:
        date(int(text[:4]), int(text[5:7]), int(text[8:10]))
    except ValueError:
        return False
    return True


def is_standard(value: str, semantic_type: str) -> bool:
    """True when the value is already in the standard format (no cleansing)."""
    if semantic_type == config.EMAIL:
        return re.fullmatch(config.EMAIL_PATTERN, value) is not None
    if semantic_type == config.PHONE:
        return re.fullmatch(config.PHONE_PATTERN, value) is not None
    if semantic_type == config.DATE_OF_BIRTH:
        return _is_real_date(value)
    raise ValueError(f"Unsupported semantic type: {semantic_type}")


def cleanse_value(value: str, semantic_type: str) -> str:
    """Deterministic conversion to the standard format; otherwise only trimming.

    Nothing is guessed: digits are never added or removed and impossible dates are
    left as they are.
    """
    text = trim_value(value)
    if semantic_type == config.PHONE:
        if re.fullmatch(config.PHONE_CONVERTIBLE_PATTERN, text):
            digits = re.sub(config.PHONE_SEPARATORS, "", text)
            if len(digits) == config.PHONE_DIGIT_COUNT:
                return f"{digits[:3]}-{digits[3:7]}-{digits[7:]}"
    elif semantic_type == config.DATE_OF_BIRTH:
        separated = re.fullmatch(config.DATE_SEPARATED_PATTERN, text)
        compact = re.fullmatch(config.DATE_COMPACT_PATTERN, text)
        parts = None
        if separated:
            parts = (separated.group(1), separated.group(3), separated.group(4))
        elif compact:
            parts = compact.groups()
        if parts:
            candidate = f"{parts[0]}-{parts[1].zfill(2)}-{parts[2].zfill(2)}"
            if _is_real_date(candidate):
                return candidate
    return text


def _looks_like(value: str, semantic_type: str) -> bool:
    """Evidence used for detection only; it is broader than the validation rule.

    A phone column may hold numbers the 3-4-4 rule rejects (landlines, country
    codes). They still show that the column holds phone numbers, so DQ can report
    them as failures.
    """
    if is_standard(cleanse_value(value, semantic_type), semantic_type):
        return True
    if semantic_type != config.PHONE:
        return False
    text = trim_value(value)
    if not _PHONE_LIKE.fullmatch(text):
        return False
    digits = re.sub(r"[^0-9]", "", text)
    return 9 <= len(digits) <= 13 and (text.startswith("+") or digits.startswith("0"))


def column_name_evidence(column_name: str) -> tuple[list[str], bool]:
    """Return (semantic types the name points to, whether a negative hint exists)."""
    spaced = re.sub(r"([a-z0-9])([A-Z])", r"\1 \2", column_name or "")
    lowered = spaced.casefold()
    tokens = [token for token in re.split(r"[^a-z0-9]+", lowered) if token]
    joined = set(tokens) | {"".join(pair) for pair in zip(tokens, tokens[1:])}
    hints = [
        semantic_type for semantic_type in config.SEMANTIC_TYPES
        if joined & config.NAME_TOKENS[semantic_type]
        or any(part in lowered for part in config.NAME_SUBSTRINGS[semantic_type])
    ]
    negative = bool(set(tokens) & config.NEGATIVE_NAME_TOKENS) or any(
        part in lowered for part in config.NEGATIVE_NAME_SUBSTRINGS
    )
    return hints, negative


def usable_values(values: Iterable[Any]) -> list[str]:
    """Drop NULL and blank values; they never count towards a match ratio."""
    result = []
    for value in values:
        if value is None:
            continue
        text = str(value)
        if trim_value(text):
            result.append(text)
    return result


def detect_semantic_type(
    column_name: str,
    values: Iterable[Any],
    source_semantic_type: str | None = None,
) -> dict[str, Any]:
    """Decide one column's semantic type from name, source metadata and values.

    DATE_OF_BIRTH requires name or source metadata evidence: dates alone never
    qualify. Without name or metadata evidence EMAIL and PHONE stay CANDIDATE.
    """
    if source_semantic_type is not None and source_semantic_type not in config.SEMANTIC_TYPES:
        raise ValueError(f"Unsupported source semantic type: {source_semantic_type}")
    samples = usable_values(values)
    valid = len(samples)
    matches = {
        semantic_type: sum(1 for value in samples if _looks_like(value, semantic_type))
        for semantic_type in config.SEMANTIC_TYPES
    }
    ratios = {key: (count / valid if valid else 0.0) for key, count in matches.items()}
    hints, negative = column_name_evidence(column_name)

    def result(semantic_type: str | None, status: str, reason: str) -> dict[str, Any]:
        evidence = {
            "name_hints": hints,
            "negative_name_hint": negative,
            "source_semantic_type": source_semantic_type,
            "match_ratios": {key: round(value, 4) for key, value in ratios.items()},
        }
        return {
            "semantic_type": semantic_type,
            "semantic_status": status,
            "semantic_reason": reason,
            "semantic_valid_count": valid,
            "semantic_match_count": matches[semantic_type] if semantic_type else 0,
            "semantic_match_ratio": float(ratios[semantic_type])
            if semantic_type and valid else None,
            "semantic_evidence": json.dumps(evidence, sort_keys=True, separators=(",", ":")),
            "semantic_ruleset_version": config.DETECTION_RULESET_VERSION,
        }

    if not valid:
        return result(source_semantic_type, config.STATUS_NO_DATA, "NO_VALID_VALUE")

    if source_semantic_type:
        if ratios[source_semantic_type] >= config.METADATA_CONFIRM_RATIO:
            return result(source_semantic_type, config.STATUS_CONFIRMED, "SOURCE_METADATA")
        return result(source_semantic_type, config.STATUS_AMBIGUOUS, "METADATA_VALUE_CONFLICT")

    if hints and not negative:
        if len(hints) > 1:
            return result(None, config.STATUS_AMBIGUOUS, "MULTIPLE_NAME_HINTS")
        hinted = hints[0]
        if ratios[hinted] >= config.NAME_CONFIRM_RATIO:
            return result(hinted, config.STATUS_CONFIRMED, "NAME_AND_VALUE")
        return result(hinted, config.STATUS_AMBIGUOUS, "NAME_VALUE_CONFLICT")

    by_value = [
        semantic_type for semantic_type in (config.EMAIL, config.PHONE)
        if ratios[semantic_type] >= config.VALUE_ONLY_RATIO
    ]
    # Value-only phone evidence needs the leading zero, so numeric IDs do not match.
    if config.PHONE in by_value:
        zero_led = sum(1 for value in samples if trim_value(value).startswith("0"))
        if zero_led / valid < config.VALUE_ONLY_RATIO:
            by_value.remove(config.PHONE)
    if len(by_value) == 1 and valid >= config.MIN_VALID_VALUES:
        if negative:
            return result(by_value[0], config.STATUS_AMBIGUOUS, "NEGATIVE_NAME_HINT")
        return result(by_value[0], config.STATUS_CANDIDATE, "VALUE_ONLY")
    if ratios[config.DATE_OF_BIRTH] >= config.NAME_CONFIRM_RATIO:
        return result(None, config.STATUS_NOT_DETECTED, "DATE_WITHOUT_BIRTH_EVIDENCE")
    return result(None, config.STATUS_NOT_DETECTED, "NO_EVIDENCE")
