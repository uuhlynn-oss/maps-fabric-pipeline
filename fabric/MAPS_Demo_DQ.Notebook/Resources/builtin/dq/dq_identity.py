"""Semantic rule targets, logical DQ run identity and result reuse (no Spark)."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Iterable
from uuid import UUID, uuid5

from semantic.semantic_config import SEMANTIC_RULE_VERSION, SEMANTIC_TYPES, STATUS_CONFIRMED

from . import dq_config

_RUN_NAMESPACE = UUID("d7e344cf-5f34-4680-9d78-7dc31b16586f")


def select_semantic_targets(
    schema_columns: list[dict[str, Any]],
    inference_rows: list[dict[str, Any]],
    schema_id: str | None = None,
) -> list[dict[str, Any]]:
    """Columns that get a semantic rule: CONFIRMED results, joined by column_position.

    Rows without semantic fields (older inference results) select nothing. A row
    that disagrees with the Schema Definition fails the run instead of applying a
    rule to the wrong column.
    """
    rules = {}
    for rule in dq_config.load_technical_rules():
        selector = json.loads(rule["target_selector_json"])
        if selector.get("type") != "SEMANTIC_TYPE":
            continue
        if selector.get("statuses") != [STATUS_CONFIRMED]:
            raise ValueError(f"{rule['rule_id']} must select CONFIRMED semantic types only")
        for semantic_type in selector.get("semantic_types", []):
            if semantic_type not in SEMANTIC_TYPES or semantic_type in rules:
                raise ValueError(f"Invalid or duplicate semantic selector in {rule['rule_id']}")
            rules[semantic_type] = rule

    confirmed = [
        row for row in inference_rows
        if row.get("semantic_status") == STATUS_CONFIRMED and row.get("semantic_type") in rules
    ]
    if not confirmed:
        return []
    names = {int(c["column_position"]): c["column_name"] for c in schema_columns}
    targets: dict[int, dict[str, Any]] = {}
    for row in confirmed:
        position = int(row["column_position"])
        if position in targets:
            raise ValueError(f"Duplicate semantic result at column_position={position}")
        if names.get(position) != row.get("column_name"):
            raise ValueError(
                f"Semantic result does not match the Schema Definition at column_position={position}"
            )
        if schema_id is not None and row.get("schema_id") != schema_id:
            raise ValueError(f"Semantic result schema_id mismatch at column_position={position}")
        rule = rules[row["semantic_type"]]
        targets[position] = {
            "column_position": position,
            "column_name": row["column_name"],
            "semantic_type": row["semantic_type"],
            "rule_id": rule["rule_id"],
            "cleansing_rule_id": rule["cleansing_rule_id"],
            "disposition": rule["disposition"],
        }
    return [targets[position] for position in sorted(targets)]


def compute_dq_run_id(batch_id: str, file_id: str, targets: Iterable[dict[str, Any]]) -> str:
    """One logical run per scope, rule versions and applied semantic decisions.

    A changed rule version, or a column that gains, loses or changes its confirmed
    semantic type, gives a new ID so an earlier result is not reused.
    """
    applied = sorted(
        [t["column_position"], t["column_name"], t["semantic_type"], t["rule_id"]]
        for t in targets
    )
    fingerprint = hashlib.sha256(
        json.dumps(applied, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return str(uuid5(_RUN_NAMESPACE, ":".join((
        "maps-dq", batch_id, file_id, dq_config.RULE_SET_VERSION,
        dq_config.CLEANSING_SET_VERSION, SEMANTIC_RULE_VERSION, fingerprint,
    ))))


def latest_attempt(file_history: list[dict[str, Any]]) -> dict[str, Any] | None:
    """The newest DQ attempt of a file, whatever its outcome. A tie returns None."""
    if not file_history:
        return None
    ordered = sorted(
        file_history, key=lambda row: (row["started_at"], row["attempt_no"]), reverse=True
    )
    first = (ordered[0]["started_at"], ordered[0]["attempt_no"])
    if len(ordered) > 1 and (ordered[1]["started_at"], ordered[1]["attempt_no"]) == first:
        return None
    return ordered[0]


def can_reuse_publication(
    file_history: list[dict[str, Any]],
    dq_run_id: str,
    candidate_run_ids: set[str] | None,
    candidate_count: int | None,
    quarantine_count: int | None,
) -> bool:
    """True only if the file's latest attempt is this run and both outputs still match it.

    The candidate table is overwritten by every run of the file, so an older success
    (A -> B -> back to A) or a later failed attempt must not be reused. Empty tables
    carry no run ID, so the recorded counts are compared as well. The counts passed
    in are those of the latest attempt; None means a table does not exist.
    """
    latest = latest_attempt(file_history)
    if latest is None or latest["dq_run_id"] != dq_run_id:
        return False
    if latest["run_status"] != "SUCCEEDED" \
            or latest["publish_status"] != dq_config.CANDIDATE_PUBLISHED:
        return False
    if candidate_run_ids is None or candidate_run_ids - {dq_run_id}:
        return False
    if latest.get("candidate_row_count") is None or latest.get("quarantine_row_count") is None:
        return False
    return (
        candidate_count == latest["candidate_row_count"]
        and quarantine_count == latest["quarantine_row_count"]
    )
