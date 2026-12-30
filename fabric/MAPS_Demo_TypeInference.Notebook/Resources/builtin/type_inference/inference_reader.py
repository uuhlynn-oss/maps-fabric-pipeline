"""Shared reader for file-level type inference metadata."""

from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.config import FILE_TYPE_INFERENCE_TABLE


def get_file_type_inference(
    spark: Any,
    batch_id: str,
    file_id: str,
    table_name: str = FILE_TYPE_INFERENCE_TABLE,
) -> DataFrame:
    """Return ordered inference metadata for one batch and Bronze file."""
    if not batch_id or not batch_id.strip():
        raise ValueError("batch_id is required")
    if not file_id or not file_id.strip():
        raise ValueError("file_id is required")
    if not spark.catalog.tableExists(table_name):
        raise ValueError(f"File Type Inference table does not exist: {table_name}")

    result = (
        spark.table(table_name)
        .filter(
            (F.col("batch_id") == batch_id)
            & (F.col("file_id") == file_id)
        )
        .orderBy("column_position")
    )
    if result.limit(1).count() == 0:
        raise ValueError(
            f"File Type Inference result not found: batch_id={batch_id}, file_id={file_id}"
        )
    return result
