"""Write one batch/file JSON combining immutable schema and inference metadata."""

import json
import os
import uuid
from typing import Any

from common.config import FILE_SCHEMA_JSON_BASE_PATH


METADATA_VERSION = "1.1"
# Added in 1.1. Written only when the inference row carries semantic detection.
SEMANTIC_FIELDS = (
    "semantic_type", "semantic_status", "semantic_reason", "semantic_valid_count",
    "semantic_match_count", "semantic_match_ratio", "semantic_evidence",
    "semantic_ruleset_version",
)


def build_file_schema_payload(
    batch_id: str,
    file_id: str,
    schema_id: str,
    schema_hash: str,
    schema_info: list[dict[str, Any]],
    inference_results: list[dict[str, Any]],
    metadata_version: str = METADATA_VERSION,
) -> dict[str, Any]:
    """Validate and combine schema and inference rows by column_position."""
    for name, value in (("batch_id", batch_id), ("file_id", file_id), ("schema_id", schema_id)):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{name} is required")
    if not isinstance(schema_hash, str) or len(schema_hash) != 64:
        raise ValueError("schema_hash must be a 64-character SHA-256 digest")
    try:
        int(schema_hash, 16)
    except ValueError as exc:
        raise ValueError("schema_hash must be a hexadecimal SHA-256 digest") from exc
    if not isinstance(metadata_version, str) or not metadata_version.strip():
        raise ValueError("metadata_version is required")
    if not schema_info:
        raise ValueError("schema_info must contain at least one column")

    def keyed(rows: list[dict[str, Any]], label: str) -> dict[int, dict[str, Any]]:
        result: dict[int, dict[str, Any]] = {}
        for row in rows:
            position = row.get("column_position")
            if isinstance(position, bool) or not isinstance(position, int) or position < 1:
                raise ValueError(f"Invalid {label} column_position: {position!r}")
            if position in result:
                raise ValueError(f"Duplicate {label} column_position: {position}")
            result[position] = row
        return result

    schema_by_position = keyed(schema_info, "schema")
    inference_by_position = keyed(inference_results, "inference")
    expected_positions = set(range(1, len(schema_info) + 1))
    if set(schema_by_position) != expected_positions:
        raise ValueError("Schema Definition column positions must be contiguous from 1")
    if len(inference_results) != len(schema_info):
        raise ValueError(
            "Schema Definition and Type Inference column count mismatch: "
            f"schema={len(schema_info)}, inference={len(inference_results)}"
        )
    if set(inference_by_position) != set(schema_by_position):
        raise ValueError("Schema Definition and Type Inference column positions do not match")

    columns = []
    required_inference = (
        "inferred_data_type", "inference_status", "inference_reason",
        "sample_count", "inference_method",
    )
    for position in sorted(schema_by_position):
        schema = schema_by_position[position]
        inference = inference_by_position[position]
        for name, expected in (("batch_id", batch_id), ("file_id", file_id), ("schema_id", schema_id)):
            if inference.get(name) != expected:
                raise ValueError(f"Type Inference {name} mismatch at column_position={position}")
        if inference.get("column_name") != schema.get("column_name"):
            raise ValueError(f"Column name mismatch at column_position={position}")
        missing = [field for field in required_inference if field not in inference]
        if missing:
            raise ValueError(f"Type Inference fields missing at column_position={position}: {missing}")
        if inference["inference_status"] not in {"SUCCESS", "NO_DATA", "UNKNOWN", "ERROR"}:
            raise ValueError(f"Unsupported inference_status at column_position={position}")
        if isinstance(inference["sample_count"], bool) or int(inference["sample_count"]) < 0:
            raise ValueError(f"Invalid sample_count at column_position={position}")
        semantic = (
            {name: inference.get(name) for name in SEMANTIC_FIELDS}
            if inference.get("semantic_status") else {}
        )
        columns.append({
            "column_position": position,
            "column_name": schema["column_name"],
            "source_data_type": schema["source_data_type"],
            "nullable": bool(schema.get("nullable", True)),
            "inferred_data_type": inference["inferred_data_type"],
            "inference_status": inference["inference_status"],
            "inference_reason": inference["inference_reason"],
            "sample_count": int(inference["sample_count"]),
            "inference_method": inference["inference_method"],
            **semantic,
        })

    return {
        "batch_id": batch_id,
        "file_id": file_id,
        "schema_id": schema_id,
        "schema_hash": schema_hash,
        "metadata_version": metadata_version,
        "column_count": len(columns),
        "columns": columns,
    }


def write_file_schema_json(
    batch_id: str,
    file_id: str,
    schema_id: str,
    schema_hash: str,
    schema_info: list[dict[str, Any]],
    inference_results: list[dict[str, Any]],
    base_path: str = FILE_SCHEMA_JSON_BASE_PATH,
) -> str:
    """Atomically write Files/schemas/{batch_id}/{file_id}.json."""
    payload = build_file_schema_payload(
        batch_id, file_id, schema_id, schema_hash, schema_info, inference_results
    )
    content = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    if base_path.startswith(("abfs://", "abfss://")):
        import notebookutils

        fs = notebookutils.fs
        directory = f"{base_path.rstrip('/')}/{batch_id}"
        target_path = f"{directory}/{file_id}.json"
        temporary_path = f"{target_path}.{uuid.uuid4().hex}.tmp"
        fs.mkdirs(directory)
        try:
            if not fs.put(temporary_path, content, True):
                raise OSError(f"Unable to write file schema JSON: {temporary_path}")
            if not fs.mv(temporary_path, target_path, create_path=False, overwrite=True):
                raise OSError(f"Unable to move file schema JSON into place: {target_path}")
        finally:
            if fs.exists(temporary_path):
                fs.rm(temporary_path)
    else:
        directory = os.path.join(base_path, batch_id)
        os.makedirs(directory, exist_ok=True)
        target_path = os.path.join(directory, f"{file_id}.json")
        temporary_path = f"{target_path}.{uuid.uuid4().hex}.tmp"
        try:
            with open(temporary_path, "w", encoding="utf-8", newline="\n") as file:
                file.write(content)
            os.replace(temporary_path, target_path)
        finally:
            if os.path.exists(temporary_path):
                os.remove(temporary_path)
    return target_path
