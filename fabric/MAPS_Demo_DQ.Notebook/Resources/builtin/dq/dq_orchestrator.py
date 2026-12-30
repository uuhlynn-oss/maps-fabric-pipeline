"""Per-file DQ orchestration, output validation, publication, and run tracking.

DQ never creates or updates Silver. Passing rows go to ``LH_MAPS_SILVER.candidate``
and rows that finally fail a semantic rule go to the shared quarantine table; the
separate ``silver_load`` notebook promotes candidate rows to Silver on demand.

The two publications are separate Delta commits. The run history is set to
PUBLISHING before the first one and becomes SUCCEEDED only after both are verified,
so a half-finished publication stays visible and is never loaded."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from common.config import BRONZE_LAKEHOUSE_NAME, BRONZE_SCHEMA, BRONZE_TABLE_PREFIX
from pyspark.sql import functions as F

from . import dq_config
from .dq_quarantine import attempt_rows, ensure_quarantine_table, write_quarantine
from .dq_repository import (
    find_commit_version,
    save_check_results,
    save_semantic_details,
    upsert_run_history,
)
from .dq_runner import (
    BATCH_ID_COLUMN,
    DQ_RUN_ID_COLUMN,
    FILE_ID_COLUMN,
    QUARANTINE_FLAG_COLUMN,
    RECORD_ID_COLUMN,
    ensure_no_corrupt_record_column,
    candidate_table_name,
    prepare_candidate_rows,
)


def ensure_candidate_schema(spark: Any) -> None:
    """Create the candidate schema in the Silver Lakehouse if it does not exist yet."""
    lakehouse, schema = dq_config.CANDIDATE_LAKEHOUSE_NAME, dq_config.CANDIDATE_SCHEMA
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {lakehouse}.{schema}")


def bronze_table_name(file_id: str) -> str:
    return f"{BRONZE_LAKEHOUSE_NAME}.{BRONZE_SCHEMA}.{BRONZE_TABLE_PREFIX}{file_id.replace('-', '')}"


def _verify_quarantine(
    spark: Any,
    published: Any,
    expected_count: int,
    has_details: bool,
    *,
    dq_run_id: str,
    attempt_no: int,
    file_id: str,
    batch_id: str,
) -> None:
    """One row per record, none in candidate, and exactly the records that finally failed."""
    keys = {
        "dq_run_id": dq_run_id, "attempt_no": attempt_no,
        "file_id": file_id, "batch_id": batch_id,
    }
    quarantined = attempt_rows(spark, **keys).select("record_id")
    count, distinct = quarantined.count(), quarantined.distinct().count()
    if count != expected_count or distinct != expected_count:
        raise RuntimeError(
            f"Quarantine row count mismatch: expected={expected_count}, rows={count}, "
            f"distinct_records={distinct}"
        )
    if expected_count:
        overlap = published.join(
            quarantined, published[RECORD_ID_COLUMN] == quarantined["record_id"], "inner"
        ).count()
        if overlap:
            raise RuntimeError(f"{overlap} records are in both candidate and quarantine")
    if has_details:
        failed = (
            spark.table(dq_config.DQ_SEMANTIC_DETAIL_TABLE)
            .filter(
                (F.col("dq_run_id") == dq_run_id)
                & (F.col("attempt_no") == attempt_no)
                & (F.col("final_result") == "FAIL")
            )
            .select("record_id").distinct()
        )
        unmatched = failed.exceptAll(quarantined).count() + quarantined.exceptAll(failed).count()
        if unmatched:
            raise RuntimeError(
                f"Quarantine and semantic detail disagree on {unmatched} records"
            )


def run_file_dq(
    *,
    spark: Any,
    bronze_df: Any,
    pipeline_run_id: str,
    dq_run_id: str,
    attempt_no: int,
    file_id: str,
    batch_id: str,
    schema_id: str,
    schema_columns: list[dict[str, Any]],
    inference_rows: list[dict[str, Any]],
    run_kind: str = "INITIAL",
) -> dict[str, Any]:
    """Process one Bronze file/batch scope and publish candidate and quarantine rows.

    A retry resumes the same ``dq_run_id`` with a larger ``attempt_no``. A rule or
    cleansing change is a new logical run and should receive a new ``dq_run_id``.

    ``bronze_df`` must be pinned to one Delta version (``read_pinned_table``): both
    outputs read one cached evaluation, and Spark recomputes lost blocks from it.
    """
    required = {
        "pipeline_run_id": pipeline_run_id,
        "dq_run_id": dq_run_id,
        "file_id": file_id,
        "batch_id": batch_id,
        "schema_id": schema_id,
    }
    missing = [name for name, value in required.items() if not isinstance(value, str) or not value.strip()]
    if missing:
        raise ValueError(f"Required DQ identifiers are missing: {missing}")
    try:
        canonical_dq_run_id = str(UUID(dq_run_id))
    except ValueError as exc:
        raise ValueError("dq_run_id must be a UUID") from exc
    if canonical_dq_run_id != dq_run_id.lower():
        raise ValueError("dq_run_id must use canonical UUID formatting")
    if isinstance(attempt_no, bool) or not isinstance(attempt_no, int) or attempt_no < 1:
        raise ValueError("attempt_no must be a positive integer")
    if run_kind not in {"INITIAL", "RETRY", "REPROCESS"}:
        raise ValueError("run_kind must be INITIAL, RETRY, or REPROCESS")

    started_at = datetime.now(timezone.utc).replace(tzinfo=None)
    history = {
        "pipeline_run_id": pipeline_run_id,
        "dq_run_id": dq_run_id,
        "attempt_no": attempt_no,
        "file_id": file_id,
        "source_batch_id": batch_id,
        "schema_id": schema_id,
        "rule_set_version": dq_config.RULE_SET_VERSION,
        "cleansing_set_version": dq_config.CLEANSING_SET_VERSION,
        "run_kind": run_kind,
        "run_status": "RUNNING",
        "started_at": started_at,
        "completed_at": None,
        "failed_stage": None,
        "error_code": None,
        "publish_status": dq_config.NOT_PUBLISHED,
    }
    upsert_run_history(spark, history)
    failed_stage = "DQ_INPUT_VALIDATION"
    table_name = candidate_table_name(file_id)
    candidate_prefix = f"{dq_config.CANDIDATE_LAKEHOUSE_NAME}.{dq_config.CANDIDATE_SCHEMA}"
    table_identifier = f"{candidate_prefix}.{table_name}"
    publishing = False
    persisted: list[Any] = []
    try:
        ensure_no_corrupt_record_column(list(bronze_df.columns))
        failed_stage = "TECHNICAL_DQ"
        candidate_df, counts, summaries, semantic = prepare_candidate_rows(
            bronze_df=bronze_df,
            batch_id=batch_id,
            file_id=file_id,
            schema_columns=schema_columns,
            inference_rows=inference_rows,
            dq_run_id=dq_run_id,
            schema_id=schema_id,
            attempt_no=attempt_no,
            persisted=persisted,
        )
        failed_stage = "OUTPUT_VALIDATION"
        # Both outputs split the one cached evaluation.
        scope = (F.col(FILE_ID_COLUMN) == file_id) & (F.col(BATCH_ID_COLUMN) == batch_id)
        evaluated = candidate_df.filter(scope)
        passed = evaluated.filter(~F.col(QUARANTINE_FLAG_COLUMN)).drop(QUARANTINE_FLAG_COLUMN)
        flagged = evaluated.filter(F.col(QUARANTINE_FLAG_COLUMN))
        expected_candidate_count = counts["candidate_row_count"]
        expected_quarantine_count = counts["quarantine_row_count"]
        actual = (passed.count(), flagged.count())
        if actual != (expected_candidate_count, expected_quarantine_count):
            raise RuntimeError(
                "Evaluated row count mismatch (candidate, quarantine): "
                f"expected={(expected_candidate_count, expected_quarantine_count)}, actual={actual}"
            )
        if counts["input_row_count"] != sum(actual) + counts["excluded_blank_row_count"]:
            raise RuntimeError(f"DQ row conservation failed before publication: {counts}")
        failed_stage = "CHECK_RESULT_SAVE"
        identifiers = {
            "dq_run_id": dq_run_id, "attempt_no": attempt_no,
            "file_id": file_id, "batch_id": batch_id,
        }
        save_check_results(spark, summaries, semantic["columns"], **identifiers)
        failed_stage = "SEMANTIC_DETAIL_SAVE"
        save_semantic_details(spark, semantic["details"], **identifiers)

        failed_stage = "PUBLISH_START"
        ensure_candidate_schema(spark)
        history.update({"publish_status": dq_config.PUBLISHING, **counts})
        upsert_run_history(spark, history)
        publishing = True

        failed_stage = "QUARANTINE_PUBLISH"
        ensure_quarantine_table(spark)
        if expected_quarantine_count:
            quarantined = flagged.select(F.col(RECORD_ID_COLUMN).alias("record_id"))
        else:
            quarantined = spark.sql("SELECT CAST(NULL AS STRING) AS record_id WHERE false")
        write_quarantine(spark, quarantined, bronze_table=bronze_table_name(file_id), **identifiers)

        failed_stage = "CANDIDATE_PUBLISH"
        token = f"maps-dq-candidate:{dq_run_id}:{attempt_no}"
        (
            passed.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .option("userMetadata", token)
            .saveAsTable(table_identifier)
        )

        failed_stage = "PUBLISH_VALIDATION"
        version = find_commit_version(spark, table_identifier, token)
        # The version of this attempt's commit, so an empty candidate is attributable too.
        published = spark.sql(f"SELECT * FROM {table_identifier} VERSION AS OF {version}")
        published_count = published.count()
        if published_count != expected_candidate_count \
                or published.filter(scope).count() != expected_candidate_count:
            raise RuntimeError(
                "Published candidate row count mismatch: "
                f"expected={expected_candidate_count}, actual={published_count}"
            )
        foreign = published.filter(F.col(DQ_RUN_ID_COLUMN) != dq_run_id).count()
        if foreign:
            raise RuntimeError(f"Published candidate holds {foreign} rows of another DQ run")
        _verify_quarantine(
            spark, published, expected_quarantine_count, semantic["details"] is not None,
            **identifiers,
        )

        failed_stage = "HISTORY_FINALIZE"
        history.update({
            "run_status": "SUCCEEDED",
            "completed_at": datetime.now(timezone.utc).replace(tzinfo=None),
            "publish_status": dq_config.CANDIDATE_PUBLISHED,
            "candidate_delta_version": version,
        })
        upsert_run_history(spark, history)
        return {
            "table_name": table_identifier,
            "quarantine_table_name": dq_config.QUARANTINE_TABLE,
            "counts": counts,
            "rule_results": summaries,
            "semantic_results": semantic["columns"],
        }
    except Exception as exc:
        print(f"[DQ] failed at {failed_stage}: {type(exc).__name__}")
        history.update({
            "run_status": "FAILED",
            "completed_at": datetime.now(timezone.utc).replace(tzinfo=None),
            "failed_stage": failed_stage,
            "error_code": type(exc).__name__,
            # A failure after publishing started leaves outputs that must not be used.
            "publish_status": (
                dq_config.PUBLISH_INCOMPLETE if publishing else dq_config.NOT_PUBLISHED
            ),
        })
        try:
            upsert_run_history(spark, history)
        except Exception as history_exc:
            # Never let a tracking failure hide the original DQ failure.
            print(f"[DQ] could not record FAILED run history: {type(history_exc).__name__}")
        raise
    finally:
        for frame in persisted:
            try:
                frame.unpersist(blocking=True)
            except Exception as cleanup_exc:  # never changes the outcome of the run
                print(f"[DQ] cache release failed: {type(cleanup_exc).__name__}")
