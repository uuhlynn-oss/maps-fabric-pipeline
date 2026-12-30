"""Write a JSON Snapshot derived from Schema Definition metadata."""

import json
import os
from typing import Any

from common.config import SCHEMA_JSON_BASE_PATH


def write_schema_json(
    schema_id: str,
    schema_hash: str,
    schema_info: list[dict[str, Any]],
    base_path: str = SCHEMA_JSON_BASE_PATH,
) -> str:
    """Write one schema snapshot to the configured Files/schemas path."""
    if not schema_id or not schema_id.strip():
        raise ValueError("schema_id is required")
    if not isinstance(schema_hash, str) or len(schema_hash) != 64:
        raise ValueError("schema_hash must be a 64-character SHA-256 digest")
    try:
        int(schema_hash, 16)
    except ValueError as exc:
        raise ValueError("schema_hash must be a hexadecimal SHA-256 digest") from exc
    if not schema_info:
        raise ValueError("schema_info must contain at least one column")

    columns = sorted(schema_info, key=lambda item: item["column_position"])
    payload = {
        "schema_id": schema_id,
        "schema_hash": schema_hash,
        "column_count": len(columns),
        "columns": [
            {
                "column_position": item["column_position"],
                "column_name": item["column_name"],
                "source_data_type": item["source_data_type"],
                "nullable": bool(item.get("nullable", True)),
            }
            for item in columns
        ],
    }

    content = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    if base_path.startswith(("abfs://", "abfss://")):
        import notebookutils

        fs = notebookutils.fs
        directory = base_path.rstrip("/")
        target_path = f"{directory}/{schema_id}.json"
        temporary_path = f"{target_path}.tmp"
        fs.mkdirs(directory)
        try:
            if not fs.put(temporary_path, content, True):
                raise OSError(f"Unable to write schema snapshot: {temporary_path}")
            if not fs.mv(temporary_path, target_path, create_path=False, overwrite=True):
                raise OSError(f"Unable to move schema snapshot into place: {target_path}")
        finally:
            if fs.exists(temporary_path):
                fs.rm(temporary_path)
    else:
        os.makedirs(base_path, exist_ok=True)
        target_path = os.path.join(base_path, f"{schema_id}.json")
        temporary_path = f"{target_path}.tmp"
        try:
            with open(temporary_path, "w", encoding="utf-8", newline="\n") as file:
                file.write(content)
            os.replace(temporary_path, target_path)
        finally:
            if os.path.exists(temporary_path):
                os.remove(temporary_path)

    return target_path
