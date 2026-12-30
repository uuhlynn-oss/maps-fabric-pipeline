"""Delta Lake repository for immutable Schema Definition records."""

from datetime import datetime, timezone
from uuid import UUID, uuid5
from typing import Any

from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from common.config import SCHEMA_DEFINITION_TABLE
from schema_management.schema_hasher import generate_schema_hash


_SCHEMA_TABLE_SCHEMA = StructType(
    [
        StructField("schema_id", StringType(), False),
        StructField("schema_hash", StringType(), False),
        StructField("column_count", IntegerType(), False),
        StructField("column_position", IntegerType(), False),
        StructField("column_name", StringType(), False),
        StructField("source_data_type", StringType(), False),
        StructField("nullable", BooleanType(), False),
        StructField("created_at", TimestampType(), False),
    ]
)

# New schema IDs are stable across independent Schema Management executions.
# Existing IDs are always read from the table first and remain authoritative.
_SCHEMA_ID_NAMESPACE = UUID("c89c732d-4754-4a13-96f7-22c272e9e2be")
_SCHEMA_WRITE_TXN_VERSION = 0


def _validate_schema_info(schema_info: list[dict[str, Any]]) -> None:
    if not schema_info:
        raise ValueError("schema_info must contain at least one column")

    positions = [item.get("column_position") for item in schema_info]
    if any(
        isinstance(position, bool) or not isinstance(position, int)
        for position in positions
    ):
        raise ValueError(f"Invalid column positions: {positions}")
    expected = list(range(1, len(schema_info) + 1))
    if sorted(positions) != expected:
        raise ValueError(f"Invalid or non-contiguous column positions: {positions}")

    raw_names = [item.get("column_name") for item in schema_info]
    if any(not isinstance(name, str) or not name.strip() for name in raw_names):
        raise ValueError("Schema contains an empty or invalid column name")
    names = [name.casefold() for name in raw_names]
    if len(set(names)) != len(names):
        raise ValueError("Schema contains duplicate column names")

    for item in schema_info:
        source_data_type = item.get("source_data_type")
        if not isinstance(source_data_type, str) or not source_data_type.strip():
            raise ValueError(
                f"Missing or invalid source_data_type for column {item.get('column_name')!r}"
            )


def _find_schema_ids(spark: Any, schema_hash: str) -> list[str]:
    if not spark.catalog.tableExists(SCHEMA_DEFINITION_TABLE):
        return []
    return [
        row["schema_id"]
        for row in (
            spark.table(SCHEMA_DEFINITION_TABLE)
            .filter(F.col("schema_hash") == schema_hash)
            .select("schema_id")
            .distinct()
            .limit(2)
            .collect()
        )
    ]


def _validate_stored_schema(
    spark: Any,
    schema_id: str,
    ordered_info: list[dict[str, Any]],
) -> None:
    stored = (
        spark.table(SCHEMA_DEFINITION_TABLE)
        .filter(F.col("schema_id") == schema_id)
        .orderBy("column_position")
        .collect()
    )
    if len(stored) != len(ordered_info):
        raise RuntimeError(f"Stored Schema Definition is incomplete: {schema_id}")
    for stored_row, requested in zip(stored, ordered_info):
        if (
            stored_row["column_position"] != requested["column_position"]
            or stored_row["column_name"] != requested["column_name"]
            or stored_row["source_data_type"]
            != str(requested["source_data_type"]).strip().lower()
        ):
            raise RuntimeError(
                "Stored Schema Definition does not match its Schema Hash: "
                f"{schema_id}"
            )


def get_or_create_schema(
    spark: Any,
    schema_hash: str,
    schema_info: list[dict[str, Any]],
) -> tuple[str, bool]:
    """Reuse a Schema Definition by hash or insert a new immutable definition.

    Returns (schema_id, is_new_schema). Existing IDs remain authoritative.
    New IDs are deterministic, and Delta transaction identifiers make the
    append idempotent for concurrent executions of the same schema hash.
    """
    if not isinstance(schema_hash, str) or len(schema_hash) != 64:
        raise ValueError("schema_hash must be a 64-character SHA-256 hex digest")
    try:
        int(schema_hash, 16)
    except ValueError as exc:
        raise ValueError("schema_hash must be a hexadecimal SHA-256 digest") from exc

    _validate_schema_info(schema_info)
    calculated_hash = generate_schema_hash(schema_info)
    if calculated_hash != schema_hash:
        raise ValueError(
            "schema_hash does not match the supplied schema_info: "
            f"provided={schema_hash}, calculated={calculated_hash}"
        )
    ordered_info = sorted(schema_info, key=lambda item: item["column_position"])

    existing_ids = _find_schema_ids(spark, schema_hash)
    if len(existing_ids) > 1:
        raise RuntimeError(
            f"Multiple schema_id values found for schema_hash={schema_hash}"
        )
    if existing_ids:
        schema_id = existing_ids[0]
        _validate_stored_schema(spark, schema_id, ordered_info)
        return schema_id, False

    schema_id = str(uuid5(_SCHEMA_ID_NAMESPACE, schema_hash))
    created_at = datetime.now(timezone.utc).replace(tzinfo=None)
    column_count = len(ordered_info)
    rows = [
        (
            schema_id,
            schema_hash,
            column_count,
            item["column_position"],
            item["column_name"],
            str(item["source_data_type"]).strip().lower(),
            bool(item.get("nullable", True)),
            created_at,
        )
        for item in ordered_info
    ]

    definition_df = spark.createDataFrame(rows, schema=_SCHEMA_TABLE_SCHEMA)
    try:
        (
            definition_df.write
            .format("delta")
            .mode("append")
            .option("txnAppId", f"maps-schema-definition:{schema_hash}")
            .option("txnVersion", _SCHEMA_WRITE_TXN_VERSION)
            .saveAsTable(SCHEMA_DEFINITION_TABLE)
        )
    except Exception as write_error:
        # Delta may reject the losing concurrent commit after its peer wins.
        # Re-read the winner so a transient OCC conflict does not fail the
        # caller or lead it to invent a different ID on retry.
        try:
            winner_ids = _find_schema_ids(spark, schema_hash)
        except Exception:
            raise write_error
        if len(winner_ids) > 1:
            raise RuntimeError(
                f"Multiple schema_id values found for schema_hash={schema_hash}"
            ) from write_error
        if winner_ids:
            winner_id = winner_ids[0]
            _validate_stored_schema(spark, winner_id, ordered_info)
            return winner_id, False
        raise
    return schema_id, True


def get_schema_definition(
    spark: Any,
    schema_id: str,
) -> list[dict[str, Any]]:
    """Read one Schema Definition ordered by its original column positions."""
    if not schema_id or not schema_id.strip():
        raise ValueError("schema_id is required")
    if not spark.catalog.tableExists(SCHEMA_DEFINITION_TABLE):
        raise ValueError(f"Schema Definition table does not exist: {SCHEMA_DEFINITION_TABLE}")

    rows = (
        spark.table(SCHEMA_DEFINITION_TABLE)
        .filter(F.col("schema_id") == schema_id)
        .orderBy("column_position")
        .collect()
    )
    if not rows:
        raise ValueError(f"Schema Definition not found: {schema_id}")

    expected_count = rows[0]["column_count"]
    if len(rows) != expected_count:
        raise RuntimeError(
            f"Schema Definition row count mismatch for {schema_id}: "
            f"expected={expected_count}, actual={len(rows)}"
        )

    return [
        {
            "column_position": row["column_position"],
            "column_name": row["column_name"],
            "source_data_type": row["source_data_type"],
            "nullable": row["nullable"],
        }
        for row in rows
    ]
