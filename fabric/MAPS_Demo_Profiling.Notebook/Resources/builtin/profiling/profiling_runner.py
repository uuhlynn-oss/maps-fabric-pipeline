"""Validate metadata and profile every column before one write.

Columns are aggregated in batches so that one Bronze scan serves many columns:
first the statistics and format counts, then the exact distinct counts, which
shuffle and therefore use smaller batches. Those metrics choose the code and
category candidates, and only the candidates are read once more to count values.
"""

from __future__ import annotations

from datetime import datetime, timezone
from time import perf_counter
from typing import Any

from .profiling_conformance import (
    build_conformance_record,
    checked_semantic_type,
    semantic_aggregates,
)
from .profiling_distribution import build_display_record, count_values, plan_display
from .profiling_functions import (
    assemble_profile,
    collect_statistics,
    column_aggregates,
    count_distinct_values,
)
from .profiling_repository import PROFILE_TABLE, save_profile_results

BRONZE_LAKEHOUSE_NAME = "LH_MAPS_Bronze"
BRONZE_SCHEMA = "dbo"
BRONZE_TABLE_PREFIX = "bronze_file_"
BRONZE_BATCH_ID_COLUMN = "__maps_meta_batch_id"
BRONZE_FILE_ID_COLUMN = "__maps_meta_file_id"
SYSTEM_COLUMN_PREFIX = "__maps_meta_"
SCHEMA_MAPPING_TABLE = "LH_MAPS_META.schema_registry.file_schema_mapping"
SCHEMA_DEFINITION_TABLE = "LH_MAPS_META.schema_registry.schema_definition"
TYPE_INFERENCE_TABLE = "LH_MAPS_META.schema_registry.file_type_inference"
VALID_TYPES = {"INTEGER", "DECIMAL", "BOOLEAN", "DATE", "TIMESTAMP", "STRING", "UNKNOWN"}
# Statuses that allow profiling to continue. Any other status fails the file.
# NO_DATA (no valid sample) and UNKNOWN (type not determined) are not failures:
# the column is recorded as UNKNOWN and profiled without type-specific stats.
PROFILABLE_INFERENCE_STATUSES = {"SUCCESS", "NO_DATA", "UNKNOWN"}
UNTYPED_INFERENCE_STATUSES = {"NO_DATA", "UNKNOWN"}
# Present only after semantic detection; older inference rows simply lack them.
SEMANTIC_INFERENCE_FIELDS = ("semantic_type", "semantic_status")
# Likewise absent from rows written before display detection.
DISPLAY_INFERENCE_FIELDS = (
    "inference_reason", "display_type", "display_type_reason", "display_type_rule_version",
)
OPTIONAL_INFERENCE_FIELDS = SEMANTIC_INFERENCE_FIELDS + DISPLAY_INFERENCE_FIELDS
# Columns per query. Measurements: docs/profiling-batch-aggregation.md.
STATISTICS_COLUMNS_PER_QUERY = 10
DISTINCT_COLUMNS_PER_QUERY = 16
DISTRIBUTION_COLUMNS_PER_QUERY = 16


class ProfilingExecutionError(RuntimeError):
    """Raised when any input column cannot be profiled completely."""


def validate_profile_input(
    dataframe: Any,
    batch_id: str,
    file_id: str,
    schema_definition: list[dict[str, Any]] | None = None,
) -> list[tuple[str, str]]:
    for name, value in (("batch_id", batch_id), ("file_id", file_id)):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{name} is required")
    if not all(character.isalnum() or character in "-_" for character in file_id):
        raise ValueError("file_id may contain only letters, digits, hyphens, and underscores")
    columns = list(dataframe.columns)
    if len(columns) != len(set(columns)):
        raise ValueError("Bronze DataFrame contains duplicate column names")
    missing = [name for name in (BRONZE_BATCH_ID_COLUMN, BRONZE_FILE_ID_COLUMN) if name not in columns]
    if missing:
        raise ValueError(f"Bronze DataFrame is missing lineage columns: {missing}")
    fields = {field.name: field.dataType.simpleString() for field in dataframe.schema.fields}
    business = [name for name in columns if not name.startswith(SYSTEM_COLUMN_PREFIX)]
    if not business:
        raise ValueError("Bronze DataFrame contains no business columns to profile")
    if schema_definition is not None:
        ordered = sorted(schema_definition, key=lambda item: item["column_position"])
        defined = [item["column_name"] for item in ordered]
        if defined != business:
            raise ValueError(
                "Schema Definition and Bronze business columns differ in count, name, or order: "
                f"schema={defined}, bronze={business}"
            )
        if [item["column_position"] for item in ordered] != list(range(1, len(ordered) + 1)):
            raise ValueError("Schema Definition column positions are incomplete or non-contiguous")
    return [(name, fields[name]) for name in business]


def validate_type_inference(
    schema_id: str,
    schema: list[dict[str, Any]],
    rows: list[Any],
) -> dict[int, dict[str, Any]]:
    inference: dict[int, dict[str, Any]] = {}
    for row in rows:
        position = row["column_position"]
        if position in inference:
            raise ProfilingExecutionError(f"Duplicate Type Inference result at position {position}")
        if row["schema_id"] != schema_id:
            raise ProfilingExecutionError(f"Type Inference schema_id mismatch at position {position}")
        status = row["inference_status"]
        if status not in PROFILABLE_INFERENCE_STATUSES:
            raise ProfilingExecutionError(
                f"Type Inference status is {status!r} at position {position}"
            )
        inferred = row["inferred_data_type"]
        if status in UNTYPED_INFERENCE_STATUSES and inferred != "UNKNOWN":
            raise ProfilingExecutionError(
                f"Type Inference {status} must have inferred type 'UNKNOWN' at position {position}, "
                f"got {inferred!r}"
            )
        if inferred not in VALID_TYPES:
            raise ProfilingExecutionError(f"Unsupported inferred type {inferred!r} at position {position}")
        inference[position] = {key: row[key] for key in
                               ("column_name", "inferred_data_type", "inference_status")}
        data = row.asDict() if hasattr(row, "asDict") else row
        inference[position].update(
            {key: data[key] for key in OPTIONAL_INFERENCE_FIELDS if key in data}
        )
    expected_positions = set(range(1, len(schema) + 1))
    if set(inference) != expected_positions:
        raise ProfilingExecutionError(
            f"Type Inference columns are incomplete: expected={sorted(expected_positions)}, "
            f"actual={sorted(inference)}"
        )
    for item in schema:
        position = item["column_position"]
        result = inference[position]
        if result["column_name"] != item["column_name"]:
            raise ProfilingExecutionError(
                f"Type Inference column mismatch at position {position}: "
                f"schema={item['column_name']!r}, inference={result['column_name']!r}"
            )
    return inference


def _metadata_for_file(
    spark: Any,
    batch_id: str,
    file_id: str,
) -> tuple[str, list[dict[str, Any]], dict[int, dict[str, Any]]]:
    from pyspark.sql import functions as F

    if not spark.catalog.tableExists(SCHEMA_MAPPING_TABLE):
        raise ProfilingExecutionError(f"Schema mapping table is missing: {SCHEMA_MAPPING_TABLE}")
    mapping = (spark.table(SCHEMA_MAPPING_TABLE).filter(F.col("file_id") == file_id)
               .select("schema_id").distinct().limit(2).collect())
    if len(mapping) != 1 or not mapping[0]["schema_id"]:
        raise ProfilingExecutionError(f"Expected one Schema Definition mapping for file_id={file_id}")
    schema_id = mapping[0]["schema_id"]
    if not spark.catalog.tableExists(SCHEMA_DEFINITION_TABLE):
        raise ProfilingExecutionError(f"Schema Definition table is missing: {SCHEMA_DEFINITION_TABLE}")
    definition = (spark.table(SCHEMA_DEFINITION_TABLE).filter(F.col("schema_id") == schema_id)
                  .select("column_position", "column_name").orderBy("column_position").collect())
    if not definition:
        raise ProfilingExecutionError(f"Schema Definition not found for schema_id={schema_id}")
    schema = [{"column_position": row["column_position"], "column_name": row["column_name"]}
              for row in definition]
    if not spark.catalog.tableExists(TYPE_INFERENCE_TABLE):
        raise ProfilingExecutionError(f"Type Inference table is missing: {TYPE_INFERENCE_TABLE}")
    inference_table = spark.table(TYPE_INFERENCE_TABLE)
    optional_columns = [name for name in OPTIONAL_INFERENCE_FIELDS if name in inference_table.columns]
    rows = (inference_table
            .filter((F.col("batch_id") == batch_id) & (F.col("file_id") == file_id))
            .select("schema_id", "column_position", "column_name", "inferred_data_type",
                    "inference_status", *optional_columns)
            .collect())
    try:
        inference = validate_type_inference(schema_id, schema, rows)
    except ProfilingExecutionError as error:
        raise ProfilingExecutionError(
            f"Type Inference validation failed for file_id={file_id}: {error}"
        ) from error
    return schema_id, schema, inference


def _column_failure(column_name: str, error: Exception) -> ProfilingExecutionError:
    # Engine messages can quote source values, so only the error type is reported.
    return ProfilingExecutionError(
        f"Profiling failed for column {column_name!r}: {type(error).__name__}; "
        "no results were saved"
    )


def _query_in_batches(
    query: Any,
    dataframe: Any,
    column_names: list[str],
    inputs: list[Any],
    batch_size: int,
) -> list[Any]:
    """Run ``query`` once per ``batch_size`` columns; one result per column."""
    results: list[Any] = []
    for start in range(0, len(inputs), batch_size):
        try:
            results.extend(query(dataframe, inputs[start:start + batch_size]))
        except Exception as error:
            raise ProfilingExecutionError(
                f"Profiling failed for columns {column_names[start:start + batch_size]}: "
                f"{type(error).__name__}; no results were saved"
            ) from None
    return results


def run_profiling(
    spark: Any,
    bronze_df: Any,
    batch_id: str,
    file_id: str,
    persist: bool = True,
    table_name: str = PROFILE_TABLE,
) -> list[dict[str, Any]]:
    """Profile one file's columns completely, then persist once."""
    columns = validate_profile_input(bronze_df, batch_id, file_id)
    from pyspark.sql import functions as F

    schema_id, definition, inference = _metadata_for_file(spark, batch_id, file_id)
    columns = validate_profile_input(bronze_df, batch_id, file_id, definition)
    batch_df = (bronze_df.filter(F.col(BRONZE_BATCH_ID_COLUMN) == batch_id)
                .filter(F.col(BRONZE_FILE_ID_COLUMN) == file_id))
    if batch_df.limit(1).count() == 0:
        raise ProfilingExecutionError(
            f"Bronze data is empty for batch_id={batch_id}, file_id={file_id}; no results were saved"
        )
    profiled_at = datetime.now(timezone.utc).replace(tzinfo=None)
    names = [name for name, _physical_type in columns]
    statistics: list[dict[str, Any]] = []
    values: list[Any] = []
    for position, column_name in enumerate(names, start=1):
        try:
            aggregates, value = column_aggregates(
                column_name, inference[position]["inferred_data_type"]
            )
            semantic_type = checked_semantic_type(inference[position]) if persist else None
            if semantic_type:
                aggregates.update(semantic_aggregates(column_name, semantic_type))
        except Exception as error:
            raise _column_failure(column_name, error) from None
        statistics.append(aggregates)
        values.append(value)
    started = perf_counter()
    statistics_results = _query_in_batches(
        collect_statistics, batch_df, names, statistics, STATISTICS_COLUMNS_PER_QUERY
    )
    statistics_seconds = perf_counter() - started
    started = perf_counter()
    distinct_results = _query_in_batches(
        count_distinct_values, batch_df, names, values, DISTINCT_COLUMNS_PER_QUERY
    )
    distinct_seconds = perf_counter() - started
    records: list[dict[str, Any]] = []
    conformance: list[dict[str, Any]] = []
    for position, (column_name, stats, distinct_count) in enumerate(
        zip(names, statistics_results, distinct_results), start=1
    ):
        try:
            record = assemble_profile(
                {**stats, "distinct_count": distinct_count},
                column_name=column_name,
                inferred_data_type=inference[position]["inferred_data_type"],
                batch_id=batch_id,
                file_id=file_id,
                schema_id=schema_id,
                column_position=position,
                profiled_at=profiled_at,
            )
            if persist:
                conformance.append(build_conformance_record(record, inference[position], stats))
        except Exception as error:
            raise _column_failure(column_name, error) from None
        records.append(record)
    if len(records) != len(columns):
        raise ProfilingExecutionError("Not all input columns produced profiles; no results were saved")
    distribution_seconds = save_seconds = 0.0
    candidates: list[int] = []
    if persist:
        plans = []
        for position, record in enumerate(records, start=1):
            try:
                plans.append(plan_display(record, inference[position]))
            except Exception as error:
                raise _column_failure(record["column_name"], error) from None
        candidates = [index for index, plan in enumerate(plans) if plan["aggregate"]]
        started = perf_counter()
        counted = dict(zip(candidates, _query_in_batches(
            count_values, batch_df, [names[index] for index in candidates],
            [values[index] for index in candidates], DISTRIBUTION_COLUMNS_PER_QUERY,
        )))
        distribution_seconds = perf_counter() - started
        display = []
        for index, (record, plan) in enumerate(zip(records, plans)):
            try:
                display.append(build_display_record(record, plan, counted.get(index)))
            except Exception as error:
                raise _column_failure(record["column_name"], error) from None
        started = perf_counter()
        save_profile_results(spark, records, conformance, table_name, display=display)
        save_seconds = perf_counter() - started
    print(
        f"Profiling timing: columns={len(names)}, "
        f"statistics_seconds={statistics_seconds:.1f}, "
        f"distinct_seconds={distinct_seconds:.1f}, "
        f"distribution_columns={len(candidates)}, "
        f"distribution_seconds={distribution_seconds:.1f}, save_seconds={save_seconds:.1f}"
    )
    return records
