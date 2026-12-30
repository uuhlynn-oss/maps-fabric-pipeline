"""Shared quarantine table for rows that finally fail a semantic DQ rule.

``LH_MAPS_SILVER.quarantine.dq_quarantine`` holds one key-only row per record and
DQ attempt. No source values are copied: they are read from the file's Bronze
table by ``record_id``, and failed columns and rules from ``dq_semantic_detail``.
Earlier attempts are kept; the current result of a file is the attempt recorded as
published by its latest DQ run.
"""

from __future__ import annotations

import random
import time
from typing import Any, Callable

from pyspark.sql import functions as F

from . import dq_config

_COLUMNS = (
    ("batch_id", "STRING"), ("file_id", "STRING"), ("dq_run_id", "STRING"),
    ("attempt_no", "INT"), ("record_id", "STRING"), ("bronze_table", "STRING"),
    ("quarantined_at", "TIMESTAMP"),
)
# Delta rejects a commit that collides with another writer; the same write can be
# applied again. Table creation by a concurrent first writer fails the same way.
_RETRYABLE = (
    "concurrentappend", "concurrentdeleteread", "concurrentdeletedelete",
    "concurrentmodification", "concurrenttransaction", "metadatachanged",
    "protocolchanged", "delta_concurrent", "delta_metadata_changed",
    "table_or_view_already_exists", "tablealreadyexists", "fieldalreadyexists",
    "fields_already_exists",
)


def with_write_retry(action: Callable[[], Any], attempts: int = 6, sleep=time.sleep) -> Any:
    """Run an idempotent write, repeating it when it collided with another writer."""
    for number in range(1, attempts + 1):
        try:
            return action()
        except Exception as exc:
            text = f"{type(exc).__name__} {exc}".lower().replace(" ", "")
            if number == attempts or not any(marker in text for marker in _RETRYABLE):
                raise
            sleep(min(2 ** number, 30) * random.uniform(0.5, 1.0))


def ensure_quarantine_table(spark: Any) -> None:
    """Create the schema and the shared table, partitioned by file so files do not collide."""
    schema = f"{dq_config.CANDIDATE_LAKEHOUSE_NAME}.{dq_config.QUARANTINE_SCHEMA}"
    columns = ", ".join(f"{name} {kind}" for name, kind in _COLUMNS)

    def create() -> None:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {dq_config.QUARANTINE_TABLE} ({columns}) "
            "USING DELTA PARTITIONED BY (file_id)"
        )

    with_write_retry(create)


def _scope(file_id: str, batch_id: str, dq_run_id: str, attempt_no: int) -> str:
    for value in (file_id, batch_id, dq_run_id):
        if not value or not all(char.isalnum() or char in "-_" for char in value):
            raise ValueError("quarantine keys may contain only letters, digits, - and _")
    return (
        f"file_id = '{file_id}' AND batch_id = '{batch_id}' "
        f"AND dq_run_id = '{dq_run_id}' AND attempt_no = {int(attempt_no)}"
    )


def write_quarantine(
    spark: Any,
    record_ids: Any,
    *,
    file_id: str,
    batch_id: str,
    dq_run_id: str,
    attempt_no: int,
    bronze_table: str,
) -> None:
    """Replace exactly this attempt's rows. ``record_ids`` is a one-column frame.

    Writing the same attempt again replaces its rows instead of adding to them, and
    an empty frame clears them.
    """
    scope = _scope(file_id, batch_id, dq_run_id, attempt_no)
    frame = record_ids.select(
        F.lit(batch_id).alias("batch_id"),
        F.lit(file_id).alias("file_id"),
        F.lit(dq_run_id).alias("dq_run_id"),
        F.lit(int(attempt_no)).cast("int").alias("attempt_no"),
        F.col("record_id"),
        F.lit(bronze_table).alias("bronze_table"),
        F.current_timestamp().alias("quarantined_at"),
    )
    with_write_retry(lambda: (
        frame.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", scope)
        .saveAsTable(dq_config.QUARANTINE_TABLE)
    ))


def attempt_rows(
    spark: Any, *, file_id: str, batch_id: str, dq_run_id: str, attempt_no: int
) -> Any:
    """Quarantined rows of one run and attempt."""
    return spark.table(dq_config.QUARANTINE_TABLE).filter(
        (F.col("file_id") == file_id)
        & (F.col("batch_id") == batch_id)
        & (F.col("dq_run_id") == dq_run_id)
        & (F.col("attempt_no") == int(attempt_no))
    )


def current_quarantine(spark: Any, file_id: str, batch_id: str) -> Any:
    """Rows of the file's current publication, or an error while none is complete."""
    from .dq_identity import latest_attempt

    rows = [
        row.asDict(recursive=True)
        for row in spark.table(dq_config.DQ_RUN_HISTORY_TABLE)
        .filter(F.col("file_id") == file_id).collect()
    ]
    latest = latest_attempt(rows)
    if (
        latest is None
        or latest["source_batch_id"] != batch_id
        or latest["run_status"] != "SUCCEEDED"
        or latest["publish_status"] != dq_config.CANDIDATE_PUBLISHED
    ):
        raise RuntimeError(
            f"The latest DQ attempt of file_id={file_id} has no complete publication "
            f"for batch_id={batch_id}"
        )
    return attempt_rows(
        spark, file_id=file_id, batch_id=batch_id,
        dq_run_id=latest["dq_run_id"], attempt_no=latest["attempt_no"],
    )
