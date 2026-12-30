"""Spark orchestration for file-level type inference."""

from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.config import (
    BRONZE_BATCH_ID_COLUMN,
    BRONZE_FILE_ID_COLUMN,
    SYSTEM_COLUMN_PREFIX,
)
from semantic import semantic_config
from semantic.semantic_detection import (
    column_name_evidence,
    detect_semantic_type,
    usable_values,
)
from . import display_type_rules
from . import inference_config as config
from .inference_rules import infer_data_type
from .inference_repository import RESULT_SCHEMA, save_file_type_inference


def _select_fallback_values(
    file_rows: DataFrame, column_names: list[str], seed: int
) -> tuple[dict[str, Any], int]:
    """Pick one non-blank value per column from the whole file, deterministically.

    One aggregation scans the file once for all requested columns and returns a
    single row to the driver. The value with the smallest seeded hash is chosen,
    so the pick does not depend on partitioning or row order.
    Returns ({column: value} for columns that have a value, total file row count).
    """
    aggregations = [F.count(F.lit(1)).alias("__total_rows")]
    for index, name in enumerate(column_names):
        text = F.col("`" + name.replace("`", "``") + "`").cast("string")
        non_blank = text.rlike(r"(?U)\S")
        picked = F.struct(F.xxhash64(text, F.lit(seed)).alias("h"), text.alias("v"))
        aggregations.append(F.min(F.when(non_blank, picked)).alias(f"c{index}"))

    row = file_rows.agg(*aggregations).first()
    values = {
        name: row[f"c{index}"]["v"]
        for index, name in enumerate(column_names)
        if row[f"c{index}"] is not None
    }
    return values, max(int(row["__total_rows"]), 1)


def _semantic_values(
    file_rows: DataFrame,
    column_name: str,
    sampled_values: list[Any],
    source_semantic_type: str | None,
) -> list[Any]:
    """Reuse the shared sample; top it up only when it is too small to decide.

    Only columns with name or source metadata evidence are topped up, with at most
    SUPPLEMENT_VALUE_LIMIT non-blank values of that column from the same file. The
    physical type inference keeps using the unchanged sample.
    """
    if len(usable_values(sampled_values)) >= semantic_config.MIN_VALID_VALUES:
        return sampled_values
    if not source_semantic_type and not column_name_evidence(column_name)[0]:
        return sampled_values
    text = F.col("`" + column_name.replace("`", "``") + "`").cast("string")
    rows = (
        file_rows
        .filter(text.rlike(r"(?U)\S"))
        .select(column_name)
        .limit(semantic_config.SUPPLEMENT_VALUE_LIMIT)
        .collect()
    )
    return [row[column_name] for row in rows]


def _display_values(
    file_rows: DataFrame,
    inferred_by_column: dict[str, dict[str, Any]],
    values_by_column: dict[str, list[Any]],
) -> dict[str, list[Any]]:
    """Values the display badge is decided from, without touching other decisions.

    The shared sample (or the semantic top-up, which holds more values) is reused.
    String columns that are still too small to decide are read once more, all in
    one bounded query of at most SUPPLEMENT_ROW_LIMIT rows.
    """
    short = [
        name for name, values in values_by_column.items()
        if inferred_by_column[name]["inferred_data_type"] == "STRING"
        and display_type_rules.needs_more_values(name, values)
    ]
    if not short:
        return values_by_column
    rows = (
        file_rows
        .select(*["`" + name.replace("`", "``") + "`" for name in short])
        .limit(display_type_rules.SUPPLEMENT_ROW_LIMIT)
        .collect()
    )
    return {**values_by_column, **{name: [row[name] for row in rows] for name in short}}


def infer_file_types(
    spark: Any,
    bronze_df: DataFrame,
    batch_id: str,
    file_id: str,
    schema_id: str,
    schema_info: list[dict[str, Any]],
    sample_fraction: float = config.DEFAULT_SAMPLE_FRACTION,
    sample_seed: int = config.DEFAULT_SAMPLE_SEED,
    max_sample_rows: int = config.DEFAULT_MAX_SAMPLE_ROWS,
    persist: bool = True,
    source_semantic_types: dict[int, str] | None = None,
) -> DataFrame:
    """Infer types from one bounded, shared sample and optionally persist results.

    A single Spark action collects at most max_sample_rows sampled records.
    This bounds driver memory while preserving the same sampled rows for every
    business column. sample_count is the non-null, non-blank count per column.
    If a column has no usable value in that sample, one deterministic non-blank
    value from the whole file column is used instead (method
    RULE_BASED_FALLBACK_SAMPLE, sample_fraction = 1 / file rows); the column is
    NO_DATA / NO_VALID_SAMPLE only when the whole column is null or blank.

    The semantic type (EMAIL, PHONE, DATE_OF_BIRTH) is decided separately from the
    physical type and stored in the ``semantic_*`` fields.
    ``source_semantic_types`` maps column_position to a type declared by source
    metadata; no pipeline input provides it yet.

    The display badge (URL, URI, identifier candidate) is a third, independent
    result stored in the ``display_type*`` fields.
    """
    required = {"batch_id": batch_id, "file_id": file_id, "schema_id": schema_id}
    missing = [
        name for name, value in required.items()
        if not isinstance(value, str) or not value.strip()
    ]
    if missing:
        raise ValueError(f"Required inference identifiers are missing: {missing}")
    if not 0 < sample_fraction <= 1:
        raise ValueError("sample_fraction must be in the interval (0, 1]")
    if max_sample_rows < 1:
        raise ValueError("max_sample_rows must be at least 1")
    if not schema_info:
        raise ValueError("schema_info must contain at least one business column")

    missing_lineage_columns = [
        name for name in (BRONZE_BATCH_ID_COLUMN, BRONZE_FILE_ID_COLUMN)
        if name not in bronze_df.columns
    ]
    if missing_lineage_columns:
        raise ValueError(
            "Bronze DataFrame is missing required lineage columns: "
            f"{missing_lineage_columns}"
        )

    column_names = [item["column_name"] for item in schema_info]
    if len(set(column_names)) != len(column_names):
        raise ValueError("schema_info contains duplicate column names")
    missing_columns = [name for name in column_names if name not in bronze_df.columns]
    if missing_columns:
        raise ValueError(f"Schema columns are missing from Bronze DataFrame: {missing_columns}")
    if any(name.startswith(SYSTEM_COLUMN_PREFIX) for name in column_names):
        raise ValueError("MAPS system columns must not be included in type inference")

    file_rows = (
        bronze_df
        .filter(F.col(BRONZE_BATCH_ID_COLUMN) == batch_id)
        .filter(F.col(BRONZE_FILE_ID_COLUMN) == file_id)
        .select(*column_names)
    )
    sampled_rows = (
        file_rows
        .sample(withReplacement=False, fraction=sample_fraction, seed=sample_seed)
        .limit(max_sample_rows)
        .collect()
    )

    inferred_by_column = {
        name: infer_data_type(row[name] for row in sampled_rows)
        for name in column_names
    }

    # A small file can yield a random sample in which a column has no usable
    # value even though the column does have data. Only for those columns, look
    # at the whole file column once (a single distributed aggregation) before
    # concluding there is no data.
    empty_columns = [
        name for name in column_names
        if inferred_by_column[name]["inference_status"] == "NO_DATA"
    ]
    fallback_columns: dict[str, float] = {}
    if empty_columns:
        fallback_values, total_rows = _select_fallback_values(
            file_rows, empty_columns, sample_seed
        )
        for name, value in fallback_values.items():
            # Same cleaning and type rules as the random sample.
            inferred_by_column[name] = infer_data_type([value])
            inferred_by_column[name]["inference_method"] = config.FALLBACK_INFERENCE_METHOD
            fallback_columns[name] = min(1.0, inferred_by_column[name]["sample_count"] / total_rows)

    declared_by_column = {
        column["column_name"]: (source_semantic_types or {}).get(int(column["column_position"]))
        for column in schema_info
    }
    semantic_values_by_column = {
        name: _semantic_values(
            file_rows, name, [row[name] for row in sampled_rows], declared_by_column[name]
        )
        for name in column_names
    }
    display_values_by_column = _display_values(
        file_rows, inferred_by_column, semantic_values_by_column
    )

    results: list[dict[str, Any]] = []
    for column in schema_info:
        column_name = column["column_name"]
        inferred = inferred_by_column[column_name]
        results.append(
            {
                "batch_id": batch_id,
                "file_id": file_id,
                "schema_id": schema_id,
                "column_position": int(column["column_position"]),
                "column_name": column_name,
                "source_data_type": str(column["source_data_type"]).strip().lower(),
                "inferred_data_type": inferred["inferred_data_type"],
                "inference_status": inferred["inference_status"],
                "inference_method": inferred["inference_method"],
                "inference_reason": inferred["inference_reason"],
                "sample_count": inferred["sample_count"],
                "sample_fraction": float(fallback_columns.get(column_name, sample_fraction)),
                "sample_seed": int(sample_seed),
                **detect_semantic_type(
                    column_name,
                    semantic_values_by_column[column_name],
                    declared_by_column[column_name],
                ),
                **display_type_rules.detect_display_type(
                    column_name,
                    inferred["inferred_data_type"],
                    display_values_by_column[column_name],
                ),
            }
        )

    if persist:
        save_file_type_inference(spark=spark, records=results)

    # Explicit schema: a semantic field can be NULL for every column of a file.
    return spark.createDataFrame(results, schema=RESULT_SCHEMA)
