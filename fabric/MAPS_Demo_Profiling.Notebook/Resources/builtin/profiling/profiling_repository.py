"""Single-commit Delta repository for complete Profiling runs.

One row per column holds the basic statistics and the format conformance counts,
so a reader never sees one of the two refreshed without the other.
"""

from __future__ import annotations

import json
from typing import Any

from .profiling_distribution import (
    CANDIDATE_TYPES, DISPLAY_FIELDS, DISPLAY_TYPES, DISTRIBUTION_STATUSES, PROVIDED,
)

PROFILE_TABLE = "LH_MAPS_META.profiling.column_profile"

_BASIC_FIELD_TYPES = (
    ("batch_id", "string"), ("file_id", "string"), ("schema_id", "string"),
    ("column_position", "int"), ("column_name", "string"),
    ("inferred_data_type", "string"), ("total_count", "bigint"),
    ("null_count", "bigint"), ("empty_count", "bigint"),
    ("distinct_count", "bigint"), ("distinct_ratio", "double"),
    ("min_length", "int"), ("max_length", "int"), ("avg_length", "double"),
    ("min_value", "string"), ("max_value", "string"), ("profiled_at", "timestamp"),
)
# Appended to the existing table by the one-time migration, so keep this order
# (docs/sql/profiling_unify_column_profile.sql).
_CONFORMANCE_FIELD_TYPES = (
    ("type_invalid_count", "bigint"), ("semantic_type", "string"),
    ("semantic_status", "string"), ("semantic_rule_version", "string"),
    ("blank_count", "bigint"), ("standard_count", "bigint"),
    ("normalizable_count", "bigint"), ("invalid_count", "bigint"),
)
# Appended after those (docs/sql/profiling_add_display_distribution.sql). All text:
# the SQL analytics endpoint does not show array or struct columns.
_DISPLAY_FIELD_TYPES = tuple((name, "string") for name in DISPLAY_FIELDS)
_FIELD_TYPES = _BASIC_FIELD_TYPES + _CONFORMANCE_FIELD_TYPES + _DISPLAY_FIELD_TYPES
_REQUIRED_FIELDS = tuple(name for name, _ in _BASIC_FIELD_TYPES)
_KEY_FIELDS = ("batch_id", "file_id", "column_position")
# Present in both inputs and stored once, so the two must agree.
_SHARED_FIELDS = (
    "column_name", "inferred_data_type", "total_count", "null_count", "profiled_at",
)
_CONFORMANCE_REQUIRED_FIELDS = (
    _KEY_FIELDS + ("schema_id",) + _SHARED_FIELDS
    + tuple(name for name, _ in _CONFORMANCE_FIELD_TYPES)
)
_SEMANTIC_COUNTS = ("standard_count", "normalizable_count", "invalid_count")
_VALID_TYPES = {"INTEGER", "DECIMAL", "BOOLEAN", "DATE", "TIMESTAMP", "STRING", "UNKNOWN"}


def _is_count(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def validate_profile_records(records: list[dict[str, Any]]) -> None:
    if not records:
        raise ValueError("records must contain at least one column profile")
    first_batch = records[0].get("batch_id")
    first_file = records[0].get("file_id")
    first_schema = records[0].get("schema_id")
    seen: set[int] = set()
    for record in records:
        missing = [field for field in _REQUIRED_FIELDS if field not in record]
        if missing:
            raise ValueError(f"profile record is missing required fields: {missing}")
        for name in ("batch_id", "file_id", "schema_id", "column_name"):
            if not isinstance(record[name], str) or not record[name].strip():
                raise ValueError(f"{name} is required for every profile record")
        # Both values go into the replaceWhere predicate.
        for name in ("batch_id", "file_id"):
            if not all(character.isalnum() or character in "-_" for character in record[name]):
                raise ValueError(f"{name} may contain only letters, digits, - and _")
        if record["batch_id"] != first_batch or record["file_id"] != first_file:
            raise ValueError("one write may contain only one batch_id and file_id")
        if record["schema_id"] != first_schema:
            raise ValueError("one write may contain only one schema_id")
        position = record["column_position"]
        if isinstance(position, bool) or not isinstance(position, int) or position < 1:
            raise ValueError("column_position must be a positive integer")
        if position in seen:
            raise ValueError(f"duplicate profiling position: {position}")
        seen.add(position)
        if record["inferred_data_type"] not in _VALID_TYPES:
            raise ValueError(f"unsupported inferred_data_type: {record['inferred_data_type']!r}")
        for name in ("total_count", "null_count", "empty_count", "distinct_count"):
            if not _is_count(record[name]):
                raise ValueError(f"{name} must be a non-negative integer")
        if record["total_count"] <= 0:
            raise ValueError("total_count must be positive")
        if record["null_count"] + record["empty_count"] > record["total_count"]:
            raise ValueError("null_count plus empty_count cannot exceed total_count")
        valid = record["total_count"] - record["null_count"] - record["empty_count"]
        if record["distinct_count"] > valid:
            raise ValueError("distinct_count cannot exceed the valid value count")
        ratio = record["distinct_ratio"]
        if ratio is not None and (
            isinstance(ratio, bool) or not isinstance(ratio, (int, float)) or not 0 <= ratio <= 1
        ):
            raise ValueError("distinct_ratio must be NULL or in the interval [0, 1]")


def _validate_conformance_counts(profile: dict[str, Any], record: dict[str, Any]) -> None:
    position = record["column_position"]
    for name in ("type_invalid_count", "blank_count"):
        if not _is_count(record[name]):
            raise ValueError(
                f"{name} must be a non-negative integer at column_position={position}"
            )
    if record["semantic_rule_version"] is None:
        # Not format checked: the counts stay NULL, which is different from 0.
        if any(record[name] is not None for name in _SEMANTIC_COUNTS):
            raise ValueError(
                f"unchecked column must have NULL semantic counts at column_position={position}"
            )
        # Without a format check blank_count is a copy of empty_count.
        if record["blank_count"] != profile["empty_count"]:
            raise ValueError(
                f"blank_count must equal empty_count at column_position={position}"
            )
        return
    if not all(_is_count(record[name]) for name in _SEMANTIC_COUNTS):
        raise ValueError(
            f"checked column must have all semantic counts at column_position={position}"
        )
    classified = sum(record[name] for name in ("null_count", "blank_count", *_SEMANTIC_COUNTS))
    if classified != record["total_count"]:
        raise ValueError(f"semantic counts do not add up at column_position={position}")


def _validate_display(profile: dict[str, Any], record: dict[str, Any]) -> None:
    position = record["column_position"]

    def fail(problem: str) -> None:
        raise ValueError(f"{problem} at column_position={position}")

    missing = [name for name in DISPLAY_FIELDS if name not in record]
    if missing:
        fail(f"display record is missing fields {missing}")
    status = record["value_distribution_status"]
    if record["display_rule_version"] is None:
        if any(record[name] is not None for name in DISPLAY_FIELDS):
            fail("unjudged column must have only NULL display fields")
        return
    if status not in DISTRIBUTION_STATUSES:
        fail(f"unsupported value_distribution_status {status!r}")
    if record["display_type"] not in (None, *DISPLAY_TYPES):
        fail(f"unsupported display_type {record['display_type']!r}")
    if (status == PROVIDED) != (record["value_distribution"] is not None):
        fail("value_distribution must be present exactly when it is PROVIDED")
    if status != PROVIDED:
        return
    if record["display_type"] not in CANDIDATE_TYPES:
        fail("only code and category candidates have a distribution")
    # The messages must not quote the stored values.
    try:
        distribution = json.loads(record["value_distribution"])
        listed = sum(item["count"] for item in distribution["top_values"])
        counts = (distribution["valid_count"], distribution["missing_count"],
                  listed + distribution["other_count"])
    except (ValueError, KeyError, TypeError):
        counts = None
    absent = profile["null_count"] + profile["empty_count"]
    valid = profile["total_count"] - absent
    if counts != (valid, absent, valid):
        fail("value_distribution counts do not add up")


def combine_profile_records(
    profiles: list[dict[str, Any]],
    conformance: list[dict[str, Any]],
    display: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Join both aggregation results 1:1 on batch, file and column position.

    Any duplicate key, missing row or disagreement raises, so nothing is written
    and the previous result of this file stays as it was.
    """
    validate_profile_records(profiles)
    by_key: dict[tuple[Any, ...], dict[str, Any]] = {}
    for record in conformance:
        missing = [field for field in _CONFORMANCE_REQUIRED_FIELDS if field not in record]
        if missing:
            raise ValueError(f"conformance record is missing required fields: {missing}")
        key = tuple(record[name] for name in _KEY_FIELDS)
        if key in by_key:
            raise ValueError(f"duplicate conformance key: {key}")
        by_key[key] = record
    profile_keys = {tuple(record[name] for name in _KEY_FIELDS) for record in profiles}
    if profile_keys != set(by_key):
        raise ValueError(
            "profile and conformance keys differ: "
            f"without_conformance={sorted(profile_keys - set(by_key), key=repr)}, "
            f"without_profile={sorted(set(by_key) - profile_keys, key=repr)}"
        )
    shown: dict[tuple[Any, ...], dict[str, Any]] = {}
    for record in display or []:
        key = tuple(record.get(name) for name in _KEY_FIELDS)
        if key in shown:
            raise ValueError(f"duplicate display key: {key}")
        shown[key] = record
    if display is not None and set(shown) != profile_keys:
        raise ValueError("profile and display keys differ")
    combined = []
    for profile in sorted(profiles, key=lambda item: item["column_position"]):
        other = by_key[tuple(profile[name] for name in _KEY_FIELDS)]
        position = profile["column_position"]
        if other["schema_id"] != profile["schema_id"]:
            raise ValueError(f"schema_id mismatch at column_position={position}")
        differing = [name for name in _SHARED_FIELDS if other[name] != profile[name]]
        if differing:
            raise ValueError(
                f"profile and conformance disagree on {differing} at column_position={position}"
            )
        _validate_conformance_counts(profile, other)
        row = {name: profile[name] for name, _ in _BASIC_FIELD_TYPES}
        row.update({name: other[name] for name, _ in _CONFORMANCE_FIELD_TYPES})
        if display is None:
            row.update(dict.fromkeys(DISPLAY_FIELDS))
        else:
            judged = shown[tuple(profile[name] for name in _KEY_FIELDS)]
            _validate_display(profile, judged)
            row.update({name: judged[name] for name in DISPLAY_FIELDS})
        combined.append(row)
    return combined


def save_profile_results(
    spark: Any,
    profiles: list[dict[str, Any]],
    conformance: list[dict[str, Any]],
    table_name: str = PROFILE_TABLE,
    display: list[dict[str, Any]] | None = None,
) -> None:
    """Replace this batch and file in one Delta commit.

    Replacing the whole scope also removes columns that an earlier run of the same
    batch and file had and this one does not. Other scopes are not touched.
    """
    if not isinstance(table_name, str) or not table_name.strip():
        raise ValueError("table_name is required")
    records = combine_profile_records(profiles, conformance, display)
    from pyspark.sql.types import (
        DoubleType, IntegerType, LongType, StringType, StructField, StructType, TimestampType,
    )

    types = {"string": StringType, "int": IntegerType, "bigint": LongType,
             "double": DoubleType, "timestamp": TimestampType}
    nullable = {"distinct_ratio", "min_length", "max_length", "avg_length", "min_value",
                "max_value", *DISPLAY_FIELDS,
                *(name for name, _ in _CONFORMANCE_FIELD_TYPES)}
    schema = StructType([
        StructField(name, types[kind](), name in nullable)
        for name, kind in _FIELD_TYPES
    ])
    exists = spark.catalog.tableExists(table_name)
    if exists:
        actual = [(field.name, field.dataType.simpleString())
                  for field in spark.table(table_name).schema.fields]
        if actual != list(_FIELD_TYPES):
            raise ValueError(
                f"Profile table schema mismatch for {table_name}; run the one-time "
                "migrations (docs/profiling-unified-table-migration.md, then "
                "docs/profiling-display-types.md) before profiling. "
                f"actual={actual}"
            )
    source = spark.createDataFrame(
        [tuple(record[name] for name, _ in _FIELD_TYPES) for record in records], schema
    )
    writer = source.write.format("delta")
    if exists:
        batch_id, file_id = records[0]["batch_id"], records[0]["file_id"]
        writer = writer.mode("overwrite").option(
            "replaceWhere", f"batch_id = '{batch_id}' AND file_id = '{file_id}'"
        )
    else:
        writer = writer.mode("errorifexists")
    writer.saveAsTable(table_name)
