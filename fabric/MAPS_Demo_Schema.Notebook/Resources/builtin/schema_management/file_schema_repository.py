"""Delta Lake repository for file-to-schema associations."""

from datetime import datetime, timezone
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from common.config import FILE_SCHEMA_MAPPING_TABLE


_MAPPING_SCHEMA = StructType(
    [
        StructField("file_id", StringType(), False),
        StructField("schema_id", StringType(), False),
        StructField("schema_hash", StringType(), False),
        StructField("mapped_at", TimestampType(), False),
    ]
)


def save_file_schema_mapping(
    spark: Any,
    file_id: str,
    schema_id: str,
    schema_hash: str,
) -> None:
    """Upsert the latest schema association for a Bronze file_id."""
    values = {
        "file_id": file_id,
        "schema_id": schema_id,
        "schema_hash": schema_hash,
    }
    missing = [key for key, value in values.items() if not isinstance(value, str) or not value.strip()]
    if missing:
        raise ValueError(f"Required mapping values are missing: {missing}")
    if len(schema_hash) != 64:
        raise ValueError("schema_hash must be a 64-character SHA-256 digest")
    try:
        int(schema_hash, 16)
    except ValueError as exc:
        raise ValueError("schema_hash must be a hexadecimal SHA-256 digest") from exc

    mapped_at = datetime.now(timezone.utc).replace(tzinfo=None)
    source = spark.createDataFrame(
        [(file_id, schema_id, schema_hash, mapped_at)],
        schema=_MAPPING_SCHEMA,
    )

    if not spark.catalog.tableExists(FILE_SCHEMA_MAPPING_TABLE):
        (
            source.write
            .format("delta")
            .mode("append")
            .saveAsTable(FILE_SCHEMA_MAPPING_TABLE)
        )
        return

    target = DeltaTable.forName(spark, FILE_SCHEMA_MAPPING_TABLE)
    (
        target.alias("target")
        .merge(source.alias("source"), "target.file_id = source.file_id")
        .whenMatchedUpdate(
            set={
                "schema_id": "source.schema_id",
                "schema_hash": "source.schema_hash",
                "mapped_at": "source.mapped_at",
            }
        )
        .whenNotMatchedInsert(
            values={
                "file_id": "source.file_id",
                "schema_id": "source.schema_id",
                "schema_hash": "source.schema_hash",
                "mapped_at": "source.mapped_at",
            }
        )
        .execute()
    )


def get_schema_id_by_file(spark: Any, file_id: str) -> str:
    """Return the unique Schema Definition ID associated with a file."""
    if not file_id or not file_id.strip():
        raise ValueError("file_id is required")
    if not spark.catalog.tableExists(FILE_SCHEMA_MAPPING_TABLE):
        raise ValueError(
            f"File-Schema Mapping table does not exist: {FILE_SCHEMA_MAPPING_TABLE}"
        )

    mapping_df = spark.table(FILE_SCHEMA_MAPPING_TABLE)
    rows = (
        mapping_df
        .filter(F.col("file_id") == file_id)
        .select("schema_id")
        .limit(2)
        .collect()
    )
    if not rows:
        raise ValueError(f"No Schema Definition mapping found for file_id={file_id}")
    if len(rows) > 1:
        raise RuntimeError(f"Multiple Schema Definition mappings found for file_id={file_id}")
    return rows[0]["schema_id"]
