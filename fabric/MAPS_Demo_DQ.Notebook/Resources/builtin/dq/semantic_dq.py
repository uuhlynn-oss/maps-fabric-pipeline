"""Semantic format rules: initial check, cleansing of failed rows, recheck.

All expressions are Spark built-ins. Results carry rule outcomes and record IDs
only, never source values: originals stay in Bronze, final values in candidate.
"""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from semantic import semantic_config
from semantic.semantic_expressions import evaluate, trim_value

RECORD_ID_COLUMN = "__maps_meta_record_id"
PASS = "PASS"
FAIL = "FAIL"


def _quoted(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def _temp(index: int, suffix: str) -> str:
    return f"__dq_sem_{index}_{suffix}"


def keep_raw_values(frame: DataFrame, targets: list[dict[str, Any]]) -> DataFrame:
    """Copy target values before any cleansing; the initial check reads these."""
    for index, target in enumerate(targets):
        frame = frame.withColumn(
            _temp(index, "raw"), F.col(_quoted(target["column_name"])).cast("string")
        )
    return frame


def apply_rules(frame: DataFrame, targets: list[dict[str, Any]]) -> DataFrame:
    """Check raw values, cleanse the failed rows and recheck with the same rule.

    A column value is replaced only when the initial check failed and the recheck
    passes. Rows that still fail keep the technically cleansed value.
    """
    for index, target in enumerate(targets):
        semantic_type = target["semantic_type"]
        raw = F.col(_temp(index, "raw"))
        check = evaluate(raw, semantic_type)
        newline_normalized = F.regexp_replace(raw, r"\r\n?", "\n")
        trimmed = trim_value(raw)
        applied = [
            F.when(newline_normalized != raw, F.lit(semantic_config.CLN_NEWLINES)),
            F.when(trimmed != newline_normalized, F.lit(semantic_config.CLN_TRIM)),
        ]
        type_rule = semantic_config.TYPE_CLEANSING_RULE.get(semantic_type)
        if type_rule:
            applied.append(F.when(check["cleansed"] != trimmed, F.lit(type_rule)))
        failed = ~check["blank"] & ~check["initial_pass"]
        frame = (
            frame
            .withColumn(_temp(index, "present"), ~check["blank"])
            .withColumn(_temp(index, "failed"), failed)
            .withColumn(_temp(index, "recheck"), check["recheck_pass"])
            .withColumn(_temp(index, "cleansing"), F.concat_ws(",", *applied))
            .withColumn(_temp(index, "value"), check["cleansed"])
        )
        name = target["column_name"]
        frame = frame.withColumn(
            name,
            F.when(
                F.col(_temp(index, "failed")) & F.col(_temp(index, "recheck")),
                F.col(_temp(index, "value")),
            ).otherwise(F.col(_quoted(name))),
        )
    return frame


def final_failure_codes(index: int, target: dict[str, Any]) -> Any:
    """Warning code array for one target: the rule ID when the recheck failed."""
    still_failing = F.col(_temp(index, "failed")) & ~F.col(_temp(index, "recheck"))
    return F.when(still_failing, F.array(F.lit(target["rule_id"]))).otherwise(
        F.array().cast("array<string>")
    )


def quarantine_flag(targets: list[dict[str, Any]]) -> Any:
    """One boolean per row: any quarantining rule still fails after cleansing."""
    flag = F.lit(False)
    for index, target in enumerate(targets):
        if target["disposition"] == "QUARANTINE":
            flag = flag | (
                F.col(_temp(index, "failed")) & ~F.col(_temp(index, "recheck"))
            )
    return flag


def column_results(frame: DataFrame, targets: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Per-column counts for the published rows, using one aggregation."""
    if not targets:
        return []

    def count_if(condition: Any) -> Any:
        return F.sum(F.when(condition, 1).otherwise(0))

    aggregations = [F.count(F.lit(1)).alias("total")]
    for index in range(len(targets)):
        present = F.col(_temp(index, "present"))
        failed = F.col(_temp(index, "failed"))
        recheck = F.col(_temp(index, "recheck"))
        aggregations += [
            count_if(present).alias(f"evaluated_{index}"),
            count_if(failed).alias(f"failed_{index}"),
            count_if(failed & recheck).alias(f"fixed_{index}"),
        ]
    row = frame.agg(*aggregations).collect()[0]
    results = []
    for index, target in enumerate(targets):
        evaluated = int(row[f"evaluated_{index}"] or 0)
        failed = int(row[f"failed_{index}"] or 0)
        fixed = int(row[f"fixed_{index}"] or 0)
        results.append({
            "column_position": target["column_position"],
            "column_name": target["column_name"],
            "semantic_type": target["semantic_type"],
            "rule_id": target["rule_id"],
            "rule_version": semantic_config.SEMANTIC_RULE_VERSION,
            "evaluated_count": evaluated,
            "null_or_blank_count": int(row["total"]) - evaluated,
            "initial_pass_count": evaluated - failed,
            "initial_fail_count": failed,
            "cleansed_pass_count": fixed,
            "final_fail_count": failed - fixed,
            "final_result": FAIL if failed - fixed else PASS,
        })
    return results


def row_details(frame: DataFrame, targets: list[dict[str, Any]]) -> DataFrame | None:
    """One row per record and column whose initial check failed."""
    record_id = (
        F.col(RECORD_ID_COLUMN) if RECORD_ID_COLUMN in frame.columns
        else F.lit(None).cast("string")
    )
    details = None
    for index, target in enumerate(targets):
        outcome = F.when(F.col(_temp(index, "recheck")), F.lit(PASS)).otherwise(F.lit(FAIL))
        part = frame.filter(F.col(_temp(index, "failed"))).select(
            record_id.alias("record_id"),
            F.lit(target["column_position"]).cast("int").alias("column_position"),
            F.lit(target["semantic_type"]).alias("semantic_type"),
            F.lit(target["rule_id"]).alias("rule_id"),
            F.lit(semantic_config.SEMANTIC_RULE_VERSION).alias("rule_version"),
            F.lit(FAIL).alias("initial_result"),
            F.col(_temp(index, "cleansing")).alias("cleansing_rule_ids"),
            outcome.alias("recheck_result"),
            outcome.alias("final_result"),
        )
        details = part if details is None else details.unionByName(part)
    return details


def value_columns(targets: list[dict[str, Any]]) -> list[str]:
    """Temporary columns holding source or cleansed values; unused after ``apply_rules``."""
    return [_temp(index, suffix) for index in range(len(targets)) for suffix in ("raw", "value")]


def temp_columns(frame: DataFrame) -> list[str]:
    return [name for name in frame.columns if name.startswith("__dq_sem_")]
