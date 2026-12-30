"""Delta repository for file-level type inference results."""

from datetime import datetime, timezone
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from common.config import FILE_TYPE_INFERENCE_TABLE
from semantic.semantic_config import SEMANTIC_STATUSES, SEMANTIC_TYPES
from .display_type_rules import INFERRED_DISPLAY_TYPES


# Added by semantic detection. Nullable, so rows written earlier stay valid and
# read as "not evaluated". (name, Spark type, SQL type for ALTER TABLE)
_SEMANTIC_FIELDS = (
    ("semantic_type", StringType, "STRING"),
    ("semantic_status", StringType, "STRING"),
    ("semantic_reason", StringType, "STRING"),
    ("semantic_valid_count", LongType, "BIGINT"),
    ("semantic_match_count", LongType, "BIGINT"),
    ("semantic_match_ratio", DoubleType, "DOUBLE"),
    ("semantic_evidence", StringType, "STRING"),
    ("semantic_ruleset_version", StringType, "STRING"),
)
SEMANTIC_FIELD_NAMES = tuple(name for name, _, _ in _SEMANTIC_FIELDS)
# Added by display badge detection, after the semantic columns. Same rules: nullable,
# NULL means "not judged". Not part of the file schema JSON or the type fingerprint.
_DISPLAY_FIELDS = (
    ("display_type", StringType, "STRING"),
    ("display_type_reason", StringType, "STRING"),
    ("display_type_valid_count", LongType, "BIGINT"),
    ("display_type_match_count", LongType, "BIGINT"),
    ("display_type_rule_version", StringType, "STRING"),
)
DISPLAY_FIELD_NAMES = tuple(name for name, _, _ in _DISPLAY_FIELDS)
_ADDED_FIELDS = _SEMANTIC_FIELDS + _DISPLAY_FIELDS

_BASE_FIELDS = [
    StructField("batch_id", StringType(), False),
    StructField("file_id", StringType(), False),
    StructField("schema_id", StringType(), False),
    StructField("column_position", IntegerType(), False),
    StructField("column_name", StringType(), False),
    StructField("source_data_type", StringType(), False),
    StructField("inferred_data_type", StringType(), False),
    StructField("inference_status", StringType(), False),
    StructField("inference_method", StringType(), False),
    StructField("inference_reason", StringType(), False),
    StructField("sample_count", LongType(), False),
    StructField("sample_fraction", DoubleType(), False),
    StructField("sample_seed", IntegerType(), False),
]
_ADDED_STRUCT_FIELDS = [
    StructField(name, kind(), True) for name, kind, _ in _ADDED_FIELDS
]
# Runner output (no timestamp yet).
RESULT_SCHEMA = StructType(_BASE_FIELDS + _ADDED_STRUCT_FIELDS)
# Added columns come last, matching the order ALTER TABLE appends them.
_INFERENCE_SCHEMA = StructType(
    _BASE_FIELDS
    + [StructField("inferred_at", TimestampType(), False)]
    + _ADDED_STRUCT_FIELDS
)

_VALID_TYPES = {
    "BOOLEAN", "TIMESTAMP", "DATE", "INTEGER", "DECIMAL", "STRING", "UNKNOWN"
}
_VALID_STATUSES = {"SUCCESS", "NO_DATA", "UNKNOWN", "ERROR"}
_MERGE_CONDITION = (
    "target.batch_id = source.batch_id "
    "AND target.file_id = source.file_id "
    "AND target.column_position = source.column_position"
)


def _validate_records(records: list[dict[str, Any]]) -> None:
    if not records:
        raise ValueError("records must contain at least one inference result")

    seen_keys: set[tuple[str, str, int]] = set()
    for record in records:
        for field in ("batch_id", "file_id", "schema_id", "column_name"):
            value = record.get(field)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{field} is required for every inference record")
        position = record.get("column_position")
        if isinstance(position, bool) or not isinstance(position, int) or position < 1:
            raise ValueError("column_position must be a positive integer")
        key = (record["batch_id"], record["file_id"], position)
        if key in seen_keys:
            raise ValueError(f"Duplicate inference key in input records: {key}")
        seen_keys.add(key)
        if record.get("inferred_data_type") not in _VALID_TYPES:
            raise ValueError(f"Unsupported inferred_data_type for {key}")
        if record.get("inference_status") not in _VALID_STATUSES:
            raise ValueError(f"Unsupported inference_status for {key}")
        if int(record.get("sample_count", -1)) < 0:
            raise ValueError(f"sample_count must be non-negative for {key}")
        fraction = float(record.get("sample_fraction", 0))
        if not 0 < fraction <= 1:
            raise ValueError(f"sample_fraction must be in (0, 1] for {key}")
        if record.get("semantic_type") not in (None, *SEMANTIC_TYPES):
            raise ValueError(f"Unsupported semantic_type for {key}")
        if record.get("semantic_status") not in (None, *SEMANTIC_STATUSES):
            raise ValueError(f"Unsupported semantic_status for {key}")
        if record.get("display_type") not in (None, *INFERRED_DISPLAY_TYPES):
            raise ValueError(f"Unsupported display_type for {key}")


def _ensure_added_columns(spark: Any, table_name: str) -> None:
    """Additive evolution of an existing table: without it MERGE drops new fields."""
    existing = {name.lower() for name in spark.table(table_name).columns}
    missing = [
        f"{name} {sql_type}"
        for name, _, sql_type in _ADDED_FIELDS
        if name not in existing
    ]
    if missing:
        spark.sql(f"ALTER TABLE {table_name} ADD COLUMNS ({', '.join(missing)})")


def save_file_type_inference(
    spark: Any,
    records: list[dict[str, Any]],
    table_name: str = FILE_TYPE_INFERENCE_TABLE,
) -> None:
    """Create the Delta table if needed, then MERGE by batch/file/column."""
    if not table_name or not table_name.strip():
        raise ValueError("table_name is required")
    _validate_records(records)

    inferred_at = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = [
        (
            record["batch_id"],
            record["file_id"],
            record["schema_id"],
            record["column_position"],
            record["column_name"],
            str(record.get("source_data_type", "string")).strip().lower(),
            record["inferred_data_type"],
            record["inference_status"],
            record.get("inference_method", "RULE_BASED_SAMPLE"),
            record.get("inference_reason", "INVALID_FORMAT"),
            int(record.get("sample_count", 0)),
            float(record.get("sample_fraction", 0.1)),
            int(record.get("sample_seed", 42)),
            inferred_at,
            *(record.get(name) for name, _, _ in _ADDED_FIELDS),
        )
        for record in records
    ]
    source = spark.createDataFrame(rows, schema=_INFERENCE_SCHEMA)

    if not spark.catalog.tableExists(table_name):
        (
            source.write
            .format("delta")
            .mode("append")
            .saveAsTable(table_name)
        )
        return

    _ensure_added_columns(spark, table_name)
    target = DeltaTable.forName(spark, table_name)
    (
        target.alias("target")
        .merge(source.alias("source"), _MERGE_CONDITION)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
