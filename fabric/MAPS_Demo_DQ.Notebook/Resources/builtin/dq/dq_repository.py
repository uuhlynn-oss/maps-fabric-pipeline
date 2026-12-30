"""Delta persistence for per-file DQ execution history, check results and row outcomes."""

from datetime import datetime, timezone
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, LongType, StringType, StructField, StructType,
    TimestampType,
)

from . import dq_config
from .dq_quarantine import with_write_retry

_HISTORY_SCHEMA = StructType([
    StructField("pipeline_run_id", StringType(), False),
    StructField("dq_run_id", StringType(), False),
    StructField("attempt_no", IntegerType(), False),
    StructField("file_id", StringType(), False),
    StructField("source_batch_id", StringType(), False),
    StructField("schema_id", StringType(), False),
    StructField("rule_set_version", StringType(), False),
    StructField("cleansing_set_version", StringType(), False),
    StructField("run_kind", StringType(), False),
    StructField("run_status", StringType(), False),
    StructField("started_at", TimestampType(), False),
    StructField("completed_at", TimestampType(), True),
    StructField("failed_stage", StringType(), True),
    StructField("error_code", StringType(), True),
    StructField("publish_status", StringType(), False),
    # Publication manifest; nullable so rows written before quarantine stay valid.
    StructField("input_row_count", LongType(), True),
    StructField("candidate_row_count", LongType(), True),
    StructField("quarantine_row_count", LongType(), True),
    StructField("excluded_blank_row_count", LongType(), True),
    StructField("candidate_delta_version", LongType(), True),
])
_ADDED_HISTORY_COLUMNS = (
    "input_row_count", "candidate_row_count", "quarantine_row_count",
    "excluded_blank_row_count", "candidate_delta_version",
)
# ``dq_check_result`` holds two kinds of rows. ``scope_type`` says which one, and
# ``scope_key`` makes the pair (rule_id, scope_key) unique inside one run attempt: a
# semantic rule has a FILE row and one row per column that it checks.
FILE_SCOPE = "FILE"
COLUMN_SCOPE = "COLUMN"
# FILE rows count non-blank rows of the file that carry the rule's warning.
_FILE_FIELDS = (
    ("rule_set_version", StringType()),
    ("affected_row_count", LongType()),
    ("evaluated_row_count", LongType()),
    ("warning_rate", DoubleType()),
)
# COLUMN rows count values of one column; NULL and blank values are not evaluated.
_COLUMN_FIELDS = (
    ("column_position", IntegerType()),
    ("column_name", StringType()),
    ("semantic_type", StringType()),
    ("rule_version", StringType()),
    ("evaluated_count", LongType()),
    ("null_or_blank_count", LongType()),
    ("initial_pass_count", LongType()),
    ("initial_fail_count", LongType()),
    ("cleansed_pass_count", LongType()),
    ("final_fail_count", LongType()),
    ("final_result", StringType()),
)
_CHECK_RESULT_SCHEMA = StructType([
    StructField("dq_run_id", StringType(), False),
    StructField("attempt_no", IntegerType(), False),
    StructField("file_id", StringType(), False),
    StructField("source_batch_id", StringType(), False),
    StructField("rule_id", StringType(), False),
    StructField("scope_key", StringType(), False),
    StructField("scope_type", StringType(), False),
    # NULL when the field does not apply to the row's scope type.
    *[StructField(name, kind, True) for name, kind in (*_FILE_FIELDS, *_COLUMN_FIELDS)],
    StructField("recorded_at", TimestampType(), False),
])


def _table_exists(spark: Any, table_name: str) -> bool:
    return spark.catalog.tableExists(table_name)


def read_pinned_table(spark: Any, table: str) -> tuple[Any, int]:
    """The table at its current Delta version, and that version.

    A plain Delta table frame reads whatever is newest at each execution. DQ reads its
    input several times and may recompute lost cache blocks, so the version is fixed.
    """
    version = int(spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").collect()[0]["version"])
    return spark.sql(f"SELECT * FROM {table} VERSION AS OF {version}"), version


def upsert_run_history(spark: Any, record: dict[str, Any]) -> None:
    """Upsert the current state of one logical DQ attempt."""
    required = [field.name for field in _HISTORY_SCHEMA.fields if not field.nullable]
    missing = [name for name in required if record.get(name) is None]
    if missing:
        raise ValueError(f"Run history fields are missing: {missing}")
    row = {field.name: record.get(field.name) for field in _HISTORY_SCHEMA.fields}
    row["started_at"] = row["started_at"] or datetime.now(timezone.utc).replace(tzinfo=None)
    source = spark.createDataFrame([row], schema=_HISTORY_SCHEMA)
    table = dq_config.DQ_RUN_HISTORY_TABLE

    def write() -> None:
        if not _table_exists(spark, table):
            # append, never overwrite: another file may create the table concurrently.
            source.write.format("delta").mode("append").saveAsTable(table)
            return
        _ensure_history_columns(spark, table)
        DeltaTable.forName(spark, table).alias("target").merge(
            source.alias("source"),
            "target.dq_run_id = source.dq_run_id AND target.attempt_no = source.attempt_no",
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

    with_write_retry(write)


def _ensure_history_columns(spark: Any, table: str) -> None:
    """Additive evolution of an existing history table: nullable BIGINT columns only."""
    existing = {name.lower() for name in spark.table(table).columns}
    missing = [name for name in _ADDED_HISTORY_COLUMNS if name not in existing]
    if missing:
        columns = ", ".join(f"{name} BIGINT" for name in missing)
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS ({columns})")


def find_commit_version(spark: Any, table: str, token: str) -> int:
    """Delta version of the one commit on ``table`` whose userMetadata equals ``token``."""
    rows = (spark.sql(f"DESCRIBE HISTORY {table}")
            .filter(F.col("userMetadata") == token).select("version").collect())
    versions = sorted({int(row["version"]) for row in rows})
    if len(versions) != 1:
        raise RuntimeError(
            f"expected exactly one Delta commit carrying the publication token, "
            f"found {len(versions)}"
        )
    return versions[0]


def build_check_rows(
    summaries: list[dict[str, Any]],
    semantic_columns: list[dict[str, Any]],
    *,
    dq_run_id: str,
    attempt_no: int,
    file_id: str,
    batch_id: str,
) -> list[dict[str, Any]]:
    """Combine both aggregates of one run attempt and validate them before any write.

    Every row is stamped with the same run scope. A missing value in a field that
    applies to the row, or a repeated (rule_id, scope_key), raises instead of
    leaving a partial or ambiguous result.
    """
    # These two also go into the replaceWhere predicate.
    for name, value in (("dq_run_id", dq_run_id), ("file_id", file_id)):
        if not isinstance(value, str) or not value \
                or not all(char.isalnum() or char in "-_" for char in value):
            raise ValueError(f"{name} may contain only letters, digits, - and _")
    if not isinstance(batch_id, str) or not batch_id.strip():
        raise ValueError("batch_id is required")
    if isinstance(attempt_no, bool) or not isinstance(attempt_no, int) or attempt_no < 1:
        raise ValueError("attempt_no must be a positive integer")
    identifiers = {
        "dq_run_id": dq_run_id, "attempt_no": attempt_no, "file_id": file_id,
        "source_batch_id": batch_id,
        "recorded_at": datetime.now(timezone.utc).replace(tzinfo=None),
    }
    rows: list[dict[str, Any]] = []
    keys: set[tuple[str, str]] = set()
    for scope_type, fields, items in (
        (FILE_SCOPE, _FILE_FIELDS, summaries),
        (COLUMN_SCOPE, _COLUMN_FIELDS, semantic_columns),
    ):
        required = ("rule_id", *(name for name, _ in fields))
        for item in items:
            missing = [name for name in required if item.get(name) is None]
            if missing:
                raise ValueError(f"{scope_type} check result fields are missing: {missing}")
            scope_key = (
                FILE_SCOPE if scope_type == FILE_SCOPE
                else f"{COLUMN_SCOPE}:{int(item['column_position'])}"
            )
            key = (item["rule_id"], scope_key)
            if key in keys:
                raise ValueError(f"Duplicate check result key (rule_id, scope_key)={key}")
            keys.add(key)
            row = {field.name: None for field in _CHECK_RESULT_SCHEMA.fields}
            for name, kind in fields:
                cast = {LongType: int, IntegerType: int, DoubleType: float}.get(type(kind))
                row[name] = cast(item[name]) if cast else item[name]
            row.update(identifiers, rule_id=item["rule_id"],
                       scope_key=scope_key, scope_type=scope_type)
            rows.append(row)
    return rows


def save_check_results(
    spark: Any,
    summaries: list[dict[str, Any]],
    semantic_columns: list[dict[str, Any]],
    *,
    dq_run_id: str,
    attempt_no: int,
    file_id: str,
    batch_id: str,
) -> None:
    """Replace this attempt's rule aggregates in one Delta commit.

    Saving the same attempt again replaces its rows, so none of an earlier save
    remain; other attempts and files are untouched. The table is created even when
    there is nothing to record, and an empty result only commits to an existing
    table when it has rows of this attempt to remove.
    """
    rows = build_check_rows(
        summaries, semantic_columns, dq_run_id=dq_run_id, attempt_no=attempt_no,
        file_id=file_id, batch_id=batch_id,
    )
    source = spark.createDataFrame(
        [tuple(row[field.name] for field in _CHECK_RESULT_SCHEMA.fields) for row in rows],
        schema=_CHECK_RESULT_SCHEMA,
    )
    table = dq_config.DQ_CHECK_RESULT_TABLE
    # build_check_rows accepted these values, so they are safe inside the predicate.
    # file_id is the partition column: writers of different files do not conflict.
    scope = f"file_id = '{file_id}' AND dq_run_id = '{dq_run_id}' AND attempt_no = {attempt_no}"

    def write() -> None:
        writer = source.write.format("delta")
        if not _table_exists(spark, table):
            # append, never overwrite: another file may create the table concurrently.
            writer.mode("append").partitionBy("file_id").saveAsTable(table)
            return
        if not rows and not spark.table(table).where(scope).limit(1).count():
            return
        writer.mode("overwrite").option("replaceWhere", scope).saveAsTable(table)

    with_write_retry(write)


def save_semantic_details(
    spark: Any,
    details: Any,
    *,
    dq_run_id: str,
    attempt_no: int,
    file_id: str,
    batch_id: str,
) -> None:
    """Replace this attempt's per-row outcomes (record IDs and rule IDs, no values)."""
    if details is None:
        return
    # Both values are checked by the caller: a canonical UUID and a positive integer.
    scope = f"dq_run_id = '{dq_run_id}' AND attempt_no = {int(attempt_no)}"
    frame = details.selectExpr(
        f"'{dq_run_id}' AS dq_run_id",
        f"CAST({int(attempt_no)} AS INT) AS attempt_no",
        "*",
    ).withColumn("file_id", F.lit(file_id)) \
        .withColumn("source_batch_id", F.lit(batch_id)) \
        .withColumn("recorded_at", F.current_timestamp())
    table = dq_config.DQ_SEMANTIC_DETAIL_TABLE

    def write() -> None:
        writer = frame.write.format("delta")
        if _table_exists(spark, table):
            writer = writer.mode("overwrite").option("replaceWhere", scope)
        else:
            writer = writer.mode("errorifexists")
        writer.saveAsTable(table)

    with_write_retry(write)
