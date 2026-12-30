"""Per-column conformance counts on raw Bronze values.

Values that do not convert to the inferred type, and, for columns with a detected
semantic type, how many raw values match the standard format, could be cleansed
to it, or cannot. ``profiling_repository`` stores them in the same row as the
column's basic statistics.
"""

from __future__ import annotations

from typing import Any

# Detection states whose format conformance is reported. DQ applies rules to
# CONFIRMED only; CANDIDATE counts help a person decide.
PROFILED_SEMANTIC_STATUSES = ("CONFIRMED", "CANDIDATE")

_SEMANTIC_COUNTS = ("standard_count", "normalizable_count", "invalid_count")
# Keeps the semantic NULL count apart from the basic one in the same query.
_SEMANTIC_PREFIX = "semantic_"


def checked_semantic_type(inference: dict[str, Any]) -> str | None:
    """The semantic type whose format conformance is counted for this column."""
    semantic_type = inference.get("semantic_type")
    if semantic_type and inference.get("semantic_status") in PROFILED_SEMANTIC_STATUSES:
        return semantic_type
    return None


def semantic_aggregates(column_name: str, semantic_type: str) -> dict[str, Any]:
    """Aggregates that classify every raw value of one column."""
    from pyspark.sql import functions as F
    from semantic.semantic_expressions import evaluate

    raw = F.col(f"`{column_name.replace('`', '``')}`").cast("string")
    check = evaluate(raw, semantic_type)
    present = ~check["blank"]

    def count_if(condition: Any) -> Any:
        return F.sum(F.when(condition, 1).otherwise(0))

    counts = {
        "null_count": count_if(raw.isNull()),
        "blank_count": count_if(raw.isNotNull() & check["blank"]),
        "standard_count": count_if(present & check["initial_pass"]),
        "normalizable_count": count_if(
            present & ~check["initial_pass"] & check["recheck_pass"]
        ),
        "invalid_count": count_if(
            present & ~check["initial_pass"] & ~check["recheck_pass"]
        ),
    }
    return {_SEMANTIC_PREFIX + name: expression for name, expression in counts.items()}


def build_conformance_record(
    profile: dict[str, Any],
    inference: dict[str, Any],
    stats: dict[str, Any],
) -> dict[str, Any]:
    """Combine one column's profile with its semantic format counts.

    ``stats`` holds the results of ``semantic_aggregates`` for a checked column.
    """
    from semantic.semantic_config import SEMANTIC_RULE_VERSION

    record = {
        name: profile.get(name)
        for name in (
            "batch_id", "file_id", "schema_id", "column_position", "column_name",
            "inferred_data_type", "total_count", "null_count", "profiled_at",
        )
    }
    record.update(
        type_invalid_count=int(profile.get("invalid_typed_value_count") or 0),
        blank_count=profile.get("empty_count"),
        semantic_type=inference.get("semantic_type"),
        semantic_status=inference.get("semantic_status"),
        semantic_rule_version=None,
        standard_count=None,
        normalizable_count=None,
        invalid_count=None,
    )
    if checked_semantic_type(inference):
        counts = {
            name: int(stats[_SEMANTIC_PREFIX + name] or 0)
            for name in ("null_count", "blank_count", *_SEMANTIC_COUNTS)
        }
        record.update(counts, semantic_rule_version=SEMANTIC_RULE_VERSION)
        classified = sum(record[name] for name in ("null_count", "blank_count", *_SEMANTIC_COUNTS))
        if classified != record["total_count"]:
            raise RuntimeError(
                f"Semantic counts do not add up at column_position={record['column_position']}: "
                f"total={record['total_count']}, classified={classified}"
            )
    return record
