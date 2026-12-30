"""Deterministic SHA-256 generation for source schema structures."""

import hashlib
import json
from collections.abc import Mapping, Sequence
from typing import Any


_HASH_FIELDS = ("column_position", "column_name", "source_data_type")


def _canonical_payload(schema_info: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    if not schema_info:
        raise ValueError("schema_info must contain at least one business column")

    normalized: list[dict[str, Any]] = []
    seen_positions: set[int] = set()
    seen_names: set[str] = set()

    for item in schema_info:
        missing = [field for field in _HASH_FIELDS if field not in item]
        if missing:
            raise ValueError(f"Schema metadata is missing required fields: {missing}")

        position = item["column_position"]
        if isinstance(position, bool) or not isinstance(position, int) or position < 1:
            raise ValueError(f"Invalid column_position: {position!r}")
        name = item["column_name"]
        source_type = item["source_data_type"]
        if not isinstance(name, str) or not name:
            raise ValueError("column_name must be a non-empty string")
        if not isinstance(source_type, str) or not source_type.strip():
            raise ValueError(f"Invalid source_data_type for column {name!r}")

        normalized_name = name.casefold()
        if position in seen_positions:
            raise ValueError(f"Duplicate column_position: {position}")
        if normalized_name in seen_names:
            raise ValueError(f"Duplicate column_name: {name}")
        seen_positions.add(position)
        seen_names.add(normalized_name)

        normalized.append(
            {
                "column_position": position,
                "column_name": name,
                "source_data_type": source_type.strip().lower(),
            }
        )

    normalized.sort(key=lambda item: item["column_position"])
    expected_positions = list(range(1, len(normalized) + 1))
    actual_positions = [item["column_position"] for item in normalized]
    if actual_positions != expected_positions:
        raise ValueError(
            f"column_position must be contiguous from 1; got {actual_positions}"
        )

    return normalized


def generate_schema_hash(schema_info: Sequence[Mapping[str, Any]]) -> str:
    """Hash ordered column position, name, and source type.

    The nullable attribute is deliberately excluded from the current hash contract.
    """
    payload = _canonical_payload(schema_info)
    canonical_json = json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()
