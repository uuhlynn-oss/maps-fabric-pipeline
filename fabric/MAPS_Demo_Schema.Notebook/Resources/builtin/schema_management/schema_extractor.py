"""Extract an ordered business-column definition from a Bronze DataFrame."""

from typing import Any

from common.config import SYSTEM_COLUMN_PREFIX


def extract_schema(
    dataframe: Any,
    system_column_prefix: str = SYSTEM_COLUMN_PREFIX,
) -> list[dict[str, Any]]:
    """Return business-column metadata in source order.

    Output positions are one-based and contiguous after MAPS system columns
    are removed. Data types use Spark's simpleString representation.
    """
    schema = getattr(dataframe, "schema", None)
    fields = getattr(schema, "fields", None)
    if fields is None:
        raise TypeError("dataframe must expose a Spark StructType schema")

    result: list[dict[str, Any]] = []
    seen_names: set[str] = set()

    for field in fields:
        name = getattr(field, "name", None)
        if not isinstance(name, str) or not name:
            raise ValueError("Schema contains a field without a valid name")
        if name.startswith(system_column_prefix):
            continue

        normalized_name = name.casefold()
        if normalized_name in seen_names:
            raise ValueError(f"Duplicate business column name: {name}")
        seen_names.add(normalized_name)

        data_type = getattr(field, "dataType", None)
        simple_string = getattr(data_type, "simpleString", None)
        if callable(simple_string):
            source_data_type = simple_string()
        elif data_type is not None:
            source_data_type = str(data_type)
        else:
            raise ValueError(f"Missing source data type for column: {name}")

        source_data_type = source_data_type.strip().lower()
        if not source_data_type:
            raise ValueError(f"Empty source data type for column: {name}")

        result.append(
            {
                "column_position": len(result) + 1,
                "column_name": name,
                "source_data_type": source_data_type,
                "nullable": bool(getattr(field, "nullable", True)),
            }
        )

    if not result:
        raise ValueError("No business columns found after excluding MAPS system columns")

    return result
