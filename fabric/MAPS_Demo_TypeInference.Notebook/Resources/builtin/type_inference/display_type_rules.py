"""Display-only candidates for URL, storage URI and identifier columns.

Pure Python (no Spark). The result is a badge for people reading a profile: it
never changes ``inferred_data_type`` or the semantic type, and DQ selects no rule
from it. It is decided from sampled values, so it is not a format check of the
whole column, and no link is opened. Results contain no source values.
Criteria: docs/profiling-display-types.md.
"""

from __future__ import annotations

import re
from collections import Counter
from typing import Any, Iterable

# Stored with every judged column. NULL in a table means "not judged".
DISPLAY_TYPE_RULE_VERSION = "display-type-1.0.0"

URL = "URL"
URI = "URI"
IDENTIFIER_CANDIDATE = "IDENTIFIER_CANDIDATE"
INFERRED_DISPLAY_TYPES = (URL, URI, IDENTIFIER_CANDIDATE)

# Share of the non-blank values that must match.
LINK_MATCH_RATIO = 0.9
IDENTIFIER_MATCH_RATIO = 0.95
# Non-blank values needed for URL, URI and UUID.
MIN_EVIDENCE = 5
MIN_EVIDENCE_WITH_NAME = 2
# A prefixed number ("INB-000123") looks like many business codes, so it needs
# either an identifier-like column name or many mostly different values.
PREFIXED_MIN_EVIDENCE_WITH_NAME = 3
PREFIXED_MIN_EVIDENCE = 20
PREFIXED_MIN_DISTINCT_RATIO = 0.9
# Below this many sampled values a column with some clue is read again.
SUPPLEMENT_THRESHOLD = PREFIXED_MIN_EVIDENCE
SUPPLEMENT_ROW_LIMIT = 500

_URL = re.compile(r"https?://[^\s/?#]+(?:[/?#]\S*)?", re.IGNORECASE)
_STORAGE_URI = re.compile(
    r"(?:(?:abfss?|wasbs?|s3[an]?|gs|hdfs|adls?|ftps?|sftp|file)://\S+|dbfs:/\S+)",
    re.IGNORECASE,
)
_UUID = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)
# Letters, one separator, at least four digits.
_PREFIXED_ID = re.compile(r"([A-Za-z]{1,10})([-_])([0-9]{4,20})")

_LINK_NAME_TOKENS = frozenset({
    "url", "urls", "uri", "uris", "link", "links", "href", "website", "homepage", "path",
})
_LINK_NAME_SUBSTRINGS = ("링크", "홈페이지", "웹사이트", "경로")
_ID_NAME_TOKENS = frozenset({
    "id", "ids", "uid", "uuid", "guid", "no", "num", "number", "key", "seq", "identifier",
})
_ID_NAME_SUBSTRINGS = ("번호", "아이디", "식별")
# A column named like a code or category is not called an identifier on the
# strength of the prefixed-number pattern.
_CODE_NAME_TOKENS = frozenset({
    "code", "codes", "cd", "sku", "type", "status", "category", "grade", "class", "flag",
})
_CODE_NAME_SUBSTRINGS = ("코드", "유형", "상태", "구분", "분류", "등급")


def name_tokens(column_name: str) -> set[str]:
    """Lower-case words of a column name, split on case changes and punctuation."""
    spaced = re.sub(r"([a-z0-9])([A-Z])", r"\1 \2", column_name or "")
    return {token for token in re.split(r"[^a-z0-9]+", spaced.casefold()) if token}


def _name_has(column_name: str, tokens: frozenset, substrings: tuple) -> bool:
    return bool(name_tokens(column_name) & tokens) or any(
        part in (column_name or "") for part in substrings
    )


def _clean(values: Iterable[Any]) -> list[str]:
    stripped = (str(value).strip() for value in values if value is not None)
    return [value for value in stripped if value]


def _matches_any_pattern(value: str) -> bool:
    return any(
        pattern.fullmatch(value) for pattern in (_URL, _STORAGE_URI, _UUID, _PREFIXED_ID)
    )


def needs_more_values(column_name: str, values: Iterable[Any]) -> bool:
    """True when the sample is too small to decide and could still show a type."""
    samples = _clean(values)
    if len(samples) >= SUPPLEMENT_THRESHOLD:
        return False
    return (
        not samples
        or _name_has(column_name, _LINK_NAME_TOKENS, _LINK_NAME_SUBSTRINGS)
        or _name_has(column_name, _ID_NAME_TOKENS, _ID_NAME_SUBSTRINGS)
        or any(_matches_any_pattern(value) for value in samples)
    )


def detect_display_type(
    column_name: str,
    inferred_data_type: str,
    values: Iterable[Any],
) -> dict[str, Any]:
    """Decide one column's URL, URI or identifier candidate badge."""
    samples = _clean(values)
    valid = len(samples)

    def result(display_type: str | None, reason: str, matched: int = 0) -> dict[str, Any]:
        return {
            "display_type": display_type,
            "display_type_reason": reason,
            "display_type_valid_count": valid,
            "display_type_match_count": matched,
            "display_type_rule_version": DISPLAY_TYPE_RULE_VERSION,
        }

    if not valid:
        return result(None, "NO_VALID_VALUE")
    # Numbers, dates and booleans are never links or identifiers here.
    if inferred_data_type != "STRING":
        return result(None, "NOT_STRING")

    urls = sum(1 for value in samples if _URL.fullmatch(value))
    uris = sum(1 for value in samples if _STORAGE_URI.fullmatch(value))
    links = urls + uris
    if links / valid >= LINK_MATCH_RATIO:
        named = _name_has(column_name, _LINK_NAME_TOKENS, _LINK_NAME_SUBSTRINGS)
        if valid < (MIN_EVIDENCE_WITH_NAME if named else MIN_EVIDENCE):
            return result(None, "INSUFFICIENT_EVIDENCE", links)
        if not uris:
            return result(URL, "URL_PATTERN", links)
        # A column that mixes both is a URI column: every URL is also a URI.
        return result(URI, "MIXED_LINK_PATTERN" if urls else "STORAGE_URI_PATTERN", links)

    id_named = _name_has(column_name, _ID_NAME_TOKENS, _ID_NAME_SUBSTRINGS)
    uuids = sum(1 for value in samples if _UUID.fullmatch(value))
    if uuids / valid >= IDENTIFIER_MATCH_RATIO:
        if valid < (MIN_EVIDENCE_WITH_NAME if id_named else MIN_EVIDENCE):
            return result(None, "INSUFFICIENT_EVIDENCE", uuids)
        return result(IDENTIFIER_CANDIDATE, "UUID_PATTERN", uuids)

    # One prefix, separator and digit count must cover the column.
    signatures = Counter(
        (match.group(1), match.group(2), len(match.group(3)))
        for match in (_PREFIXED_ID.fullmatch(value) for value in samples) if match
    )
    matched = signatures.most_common(1)[0][1] if signatures else 0
    if matched / valid >= IDENTIFIER_MATCH_RATIO:
        if _name_has(column_name, _CODE_NAME_TOKENS, _CODE_NAME_SUBSTRINGS):
            return result(None, "CODE_LIKE_NAME", matched)
        if valid < (PREFIXED_MIN_EVIDENCE_WITH_NAME if id_named else PREFIXED_MIN_EVIDENCE):
            return result(None, "INSUFFICIENT_EVIDENCE", matched)
        if not id_named and len(set(samples)) / valid < PREFIXED_MIN_DISTINCT_RATIO:
            return result(None, "REPEATED_WITHOUT_ID_NAME", matched)
        return result(IDENTIFIER_CANDIDATE, "PREFIXED_ID_PATTERN", matched)

    return result(None, "NO_PATTERN")
