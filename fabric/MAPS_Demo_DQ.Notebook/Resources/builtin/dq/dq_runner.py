"""Spark execution for one file and source batch."""

from __future__ import annotations

import json
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType

from . import dq_config, semantic_dq
from .dq_identity import select_semantic_targets
from .technical_rules import select_rule_targets
from .spark_worker_functions import build_dq_worker_functions

FILE_ID_COLUMN = "__maps_meta_file_id"
BATCH_ID_COLUMN = "__maps_meta_batch_id"
DQ_RUN_ID_COLUMN = "__maps_dq_run_id"
# Persisted as a JSON array text (e.g. '["DQ_REPLACEMENT_CHARACTER"]', '[]' if clean):
# Fabric Delta tables do not support ARRAY columns.
DQ_WARNINGS_COLUMN = "__maps_dq_warning_codes"
# True when a semantic rule with disposition QUARANTINE still fails after cleansing.
# It exists only between preparation and publication; candidate never carries it.
QUARANTINE_FLAG_COLUMN = "__maps_dq_quarantine"
RECORD_ID_COLUMN = "__maps_meta_record_id"
_WARNINGS_ARRAY_COLUMN = "__dq_warning_array"
# Only in the cached evaluation; never written to a table.
_BLANK_COLUMN = "__maps_dq_blank"
_ATTEMPT_COLUMN = "__maps_dq_attempt_no"
# Bronze reads CSV with FAILFAST, so a malformed file fails the whole Bronze load and never
# reaches DQ. A corrupt-record column therefore means Bronze changed to a permissive reader.
# DQ has no policy for those rows yet, so it refuses the input instead of treating them as valid.
UNSUPPORTED_CORRUPT_RECORD_COLUMNS = ("__maps_corrupt_record", "_corrupt_record")


def _quoted(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def ensure_no_corrupt_record_column(columns: list[str]) -> None:
    """Fail loudly if Bronze starts exposing parse-failure rows that DQ does not handle."""
    found = [name for name in UNSUPPORTED_CORRUPT_RECORD_COLUMNS if name in columns]
    if found:
        raise ValueError(
            f"Bronze exposes corrupt-record column(s) {found}, but parse-failure rows are not "
            "supported by DQ: Bronze must fail malformed CSV files (FAILFAST). Define a parse "
            "Quarantine policy before enabling a permissive Bronze reader."
        )


def prepare_candidate_rows(
    bronze_df: DataFrame,
    batch_id: str,
    file_id: str,
    schema_columns: list[dict[str, Any]],
    inference_rows: list[dict[str, Any]],
    dq_run_id: str,
    schema_id: str | None = None,
    *,
    attempt_no: int,
    persisted: list[DataFrame],
) -> tuple[DataFrame, dict[str, Any], list[dict[str, Any]], dict[str, Any]]:
    """Filter the file scope, cleanse deterministically, evaluate rows and count rule flags.

    The returned frame holds every non-blank row; ``__maps_dq_quarantine`` tells the
    publisher which rows go to quarantine instead of candidate. Rule counts, column
    counts and details cover all of them. Warnings alone never quarantine a row.

    The evaluation is cached in memory and on disk, and the returned frame and details
    read from that cache. The cached frame is appended to ``persisted`` as soon as it
    exists; the caller must unpersist it, also when this function raises. Spark
    recomputes lost cache blocks from ``bronze_df``, so pass a frame pinned to one
    Delta version (``dq_repository.read_pinned_table``).

    Columns with a CONFIRMED semantic type are checked on the raw value, cleansed
    where that check failed and rechecked with the same rule. The fourth return
    value holds per-column counts (``columns``) and per-row outcomes (``details``).

    Every scoped row ends in candidate, quarantine or the all-blank exclusion; there is no
    parse Quarantine because malformed CSV never reaches DQ (see ``UNSUPPORTED_...``)."""
    for field, value in (("batch_id", batch_id), ("file_id", file_id), ("dq_run_id", dq_run_id)):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{field} is required")
    ensure_no_corrupt_record_column(bronze_df.columns)
    missing_lineage = [name for name in (FILE_ID_COLUMN, BATCH_ID_COLUMN) if name not in bronze_df.columns]
    if missing_lineage:
        raise ValueError(f"Bronze lineage columns are missing: {missing_lineage}")

    schema_names = [str(column["column_name"]) for column in schema_columns]
    if not schema_names:
        raise ValueError("Schema Definition must contain at least one column")
    missing_columns = [name for name in schema_names if name not in bronze_df.columns]
    if missing_columns:
        raise ValueError(f"Schema columns are missing from Bronze: {missing_columns}")
    reserved_conflicts = [name for name in bronze_df.columns if name.startswith("__maps_dq_")]
    if reserved_conflicts:
        raise ValueError(f"Bronze columns use reserved DQ namespace: {reserved_conflicts}")
    scoped = bronze_df.filter(
        (F.col(_quoted(FILE_ID_COLUMN)) == file_id)
        & (F.col(_quoted(BATCH_ID_COLUMN)) == batch_id)
    )
    input_count = scoped.count()
    if input_count == 0:
        raise ValueError(f"No Bronze rows for file_id={file_id}, batch_id={batch_id}")

    valid_scoped = scoped

    cleansing_rules = dq_config.load_cleansing_rules()
    cleansing_ids = {row["cleansing_rule_id"] for row in cleansing_rules}
    technical_cleansing = {"CLN_NORMALIZE_NEWLINES", "CLN_TRIM_BOUNDARY_WHITESPACE"}
    semantic_cleansing = {"CLN_SEMANTIC_PHONE_FORMAT", "CLN_SEMANTIC_DATE_FORMAT"}
    if cleansing_ids != technical_cleansing | semantic_cleansing:
        raise ValueError(f"Unsupported cleansing catalog entries: {sorted(cleansing_ids)}")
    for row in cleansing_rules:
        expected = (
            "ALL_SCHEMA_COLUMNS" if row["cleansing_rule_id"] in technical_cleansing
            else "SEMANTIC_TYPE"
        )
        if json.loads(row["target_selector_json"]).get("type") != expected:
            raise ValueError(f"{row['cleansing_rule_id']} must select {expected}")
    technical_rules = dq_config.load_technical_rules()
    rule_ids = {row["rule_id"] for row in technical_rules}
    supported_rule_ids = {
        "DQ_INFERRED_TYPE_FORMAT",
        "DQ_REPLACEMENT_CHARACTER",
        "DQ_UNEXPECTED_CONTROL_CHARACTER",
        "DQ_SEMANTIC_EMAIL_FORMAT",
        "DQ_SEMANTIC_PHONE_FORMAT",
        "DQ_SEMANTIC_BIRTH_DATE",
    }
    if not rule_ids or rule_ids - supported_rule_ids:
        raise ValueError(f"Unsupported technical DQ catalog entries: {sorted(rule_ids - supported_rule_ids)}")
    selectors = {
        row["rule_id"]: json.loads(row["target_selector_json"])
        for row in technical_rules
    }
    format_selector = selectors.get("DQ_INFERRED_TYPE_FORMAT", {})
    if "DQ_INFERRED_TYPE_FORMAT" in rule_ids:
        if format_selector.get("type") != "INFERRED_TYPE":
            raise ValueError("DQ_INFERRED_TYPE_FORMAT must select INFERRED_TYPE columns")
        targets = select_rule_targets(
            schema_columns,
            inference_rows,
            allowed_types={str(value).upper() for value in format_selector.get("types", [])},
            allowed_statuses={str(value).upper() for value in format_selector.get("statuses", [])},
        )
    else:
        targets = {}
    for rule_id in ("DQ_REPLACEMENT_CHARACTER", "DQ_UNEXPECTED_CONTROL_CHARACTER"):
        if rule_id in rule_ids and selectors[rule_id].get("type") != "ALL_SCHEMA_COLUMNS":
            raise ValueError(f"{rule_id} must select ALL_SCHEMA_COLUMNS")

    semantic_targets = select_semantic_targets(schema_columns, inference_rows, schema_id)
    for target in semantic_targets:
        # The standard phone format has hyphens, so a numeric inferred type no longer applies.
        if target["semantic_type"] == "PHONE":
            targets.pop(target["column_name"], None)

    cleanse_for_worker, issues_for_worker = build_dq_worker_functions(rule_ids)
    cleanse_udf = F.udf(cleanse_for_worker, StringType())
    issues_udf = F.udf(
        issues_for_worker,
        ArrayType(StringType(), containsNull=False),
    )
    result = semantic_dq.keep_raw_values(valid_scoped, semantic_targets)
    for name in schema_names:
        result = result.withColumn(name, cleanse_udf(F.col(_quoted(name))))
    result = semantic_dq.apply_rules(result, semantic_targets)

    warning_arrays = []
    for name in schema_names:
        inferred = targets.get(name)
        issue_name = f"__dq_issues_{len(warning_arrays)}"
        while issue_name in result.columns:
            issue_name += "_internal"
        result = result.withColumn(
            issue_name,
            issues_udf(F.col(_quoted(name)), F.lit(inferred)),
        )
        warning_arrays.append(issue_name)
    warning_expr = F.array().cast("array<string>")
    for name in warning_arrays:
        warning_expr = F.array_union(warning_expr, F.col(_quoted(name)))
    for index, target in enumerate(semantic_targets):
        warning_expr = F.array_union(
            warning_expr, semantic_dq.final_failure_codes(index, target)
        )
    # Keep a transient ARRAY for rule aggregation; only its JSON text is persisted.
    result = result.withColumn(_WARNINGS_ARRAY_COLUMN, warning_expr)
    result = result.withColumn(DQ_RUN_ID_COLUMN, F.lit(dq_run_id))

    # Blank logical rows have no usable cell values and are excluded by pipeline control.
    nonblank = None
    for name in schema_names:
        current = F.col(_quoted(name)).isNotNull() & (F.length(F.trim(F.col(_quoted(name)))) > 0)
        nonblank = current if nonblank is None else (nonblank | current)
    result = (
        result
        .withColumn(_BLANK_COLUMN, ~nonblank)
        .withColumn(QUARANTINE_FLAG_COLUMN, semantic_dq.quarantine_flag(semantic_targets))
        .withColumn(DQ_WARNINGS_COLUMN, F.to_json(F.col(_WARNINGS_ARRAY_COLUMN)))
        # Spark shares a cache between identical plans. This keeps each attempt's cache its
        # own, so releasing it never touches another attempt running in the same session.
        .withColumn(_ATTEMPT_COLUMN, F.lit(int(attempt_no)))
    )
    # Every count, column result, detail and output below reads this one evaluation. Source
    # and intermediate values are not needed any more and are kept out of the cache.
    evaluated = result.drop(*warning_arrays, *semantic_dq.value_columns(semantic_targets))
    evaluated = evaluated.persist(StorageLevel.MEMORY_AND_DISK)
    persisted.append(evaluated)

    # This aggregation reads every partition, which fills the cache.
    blank = F.col(_BLANK_COLUMN)
    totals = evaluated.agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum(F.when(blank, 1).otherwise(0)).alias("blank"),
        F.sum(F.when(~blank & F.col(QUARANTINE_FLAG_COLUMN), 1).otherwise(0)).alias("quarantine"),
    ).collect()[0]
    blank_count = int(totals["blank"] or 0)
    evaluated_count = int(totals["rows"]) - blank_count
    quarantine_count = int(totals["quarantine"] or 0)

    candidate_df = evaluated.filter(~blank).drop(_BLANK_COLUMN, _ATTEMPT_COLUMN)
    if any(t["disposition"] == "QUARANTINE" for t in semantic_targets):
        _require_unique_record_ids(candidate_df, evaluated_count)
    candidate_count = evaluated_count - quarantine_count

    summaries: list[dict[str, Any]] = []
    for rule in technical_rules:
        rule_id = rule["rule_id"]
        issue_count = (
            candidate_df
            .filter(F.array_contains(F.col(_WARNINGS_ARRAY_COLUMN), rule_id))
            .count()
        )
        if issue_count:
            summaries.append({
                "rule_id": rule_id,
                "rule_set_version": dq_config.RULE_SET_VERSION,
                "affected_row_count": issue_count,
                "evaluated_row_count": evaluated_count,
                "warning_rate": issue_count / evaluated_count if evaluated_count else 0.0,
            })
    semantic = {
        "columns": semantic_dq.column_results(candidate_df, semantic_targets),
        "details": semantic_dq.row_details(candidate_df, semantic_targets),
    }
    candidate_df = candidate_df.drop(
        _WARNINGS_ARRAY_COLUMN, *semantic_dq.temp_columns(candidate_df)
    )

    counts = {
        "input_row_count": input_count,
        "candidate_row_count": candidate_count,
        "quarantine_row_count": quarantine_count,
        "excluded_blank_row_count": blank_count,
    }
    if input_count != candidate_count + quarantine_count + blank_count:
        raise RuntimeError(f"DQ row conservation failed: {counts}")
    return candidate_df, counts, summaries, semantic


def _require_unique_record_ids(frame: DataFrame, row_count: int) -> None:
    """Quarantine and its detail rows are keyed by record ID, so it must identify a row."""
    if RECORD_ID_COLUMN not in frame.columns:
        raise ValueError(
            f"Bronze has no {RECORD_ID_COLUMN}; rows cannot be quarantined. Reload the file."
        )
    distinct = frame.select(F.col(RECORD_ID_COLUMN)).where(
        F.col(RECORD_ID_COLUMN).isNotNull()
    ).distinct().count()
    if distinct != row_count:
        raise ValueError(
            f"{RECORD_ID_COLUMN} must be present and unique: rows={row_count}, "
            f"distinct={distinct}"
        )


def candidate_table_name(file_id: str) -> str:
    if not file_id or not all(char.isalnum() or char in "-_" for char in file_id):
        raise ValueError("file_id contains unsupported characters")
    return dq_config.CANDIDATE_TABLE_PREFIX + file_id.replace("-", "")
