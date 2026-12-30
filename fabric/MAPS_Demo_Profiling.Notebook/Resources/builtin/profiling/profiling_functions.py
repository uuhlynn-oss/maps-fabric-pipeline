"""Exact, type-aware Spark statistics for Bronze columns."""

from __future__ import annotations

from decimal import Decimal, ROUND_HALF_UP
from typing import Any


def _quoted_column(name: str, functions: Any) -> Any:
    return functions.col(f"`{name.replace('`', '``')}`")


# Spark's string cast only reads yyyy-MM-dd, but type inference also accepts these
# formats as DATE, so DATE columns are parsed with the same formats explicitly.
_DATE_FORMATS = (
    (r"^\d{4}-\d{2}-\d{2}$", "yyyy-MM-dd"),
    (r"^\d{4}/\d{2}/\d{2}$", "yyyy/MM/dd"),
    (r"^\d{4}\.\d{2}\.\d{2}$", "yyyy.MM.dd"),
    (r"^\d{8}$", "yyyyMMdd"),
)


def _parse_date(raw: Any, functions: Any) -> Any:
    """Strictly parse a column as DATE using every format type inference accepts.

    Unparseable values (wrong shape or non-existent dates) become NULL.
    """
    text = functions.trim(raw.cast("string"))
    parsed = [
        functions.when(
            text.rlike(pattern),
            functions.try_to_timestamp(text, functions.lit(date_format)).cast("date"),
        )
        for pattern, date_format in _DATE_FORMATS
    ]
    return functions.coalesce(*parsed)


def _round_half_up(value: float, places: int) -> float:
    quantum = Decimal(1).scaleb(-places)
    return float(Decimal(str(value)).quantize(quantum, rounding=ROUND_HALF_UP))


def _build_profile_record(
    stats: Any,
    column_name: str,
    inferred_data_type: str,
    batch_id: str,
    file_id: str,
    schema_id: str,
    column_position: int,
    profiled_at: Any,
) -> dict[str, Any]:
    total = int(stats["total_count"] or 0)
    nulls = int(stats["null_count"] or 0)
    empty = int(stats["empty_count"] or 0)
    valid = total - nulls - empty
    distinct = int(stats["distinct_count"] or 0)
    return {
        "batch_id": batch_id,
        "file_id": file_id,
        "schema_id": schema_id,
        "column_position": column_position,
        "column_name": column_name,
        "inferred_data_type": inferred_data_type,
        "total_count": total,
        "null_count": nulls,
        "empty_count": empty,
        "distinct_count": distinct,
        "distinct_ratio": _round_half_up(distinct / valid, 6) if valid else None,
        "min_length": stats["min_length"],
        "max_length": stats["max_length"],
        "avg_length": _round_half_up(float(stats["avg_length"]), 2)
        if stats["avg_length"] is not None else None,
        "min_value": stats["min_value"],
        "max_value": stats["max_value"],
        "profiled_at": profiled_at,
    }


# Statistics that a column's type does not have, and therefore are not aggregated.
_NOT_APPLICABLE = {
    "min_length": None, "max_length": None, "avg_length": None,
    "min_value": None, "max_value": None, "invalid_typed_value_count": 0,
}


def column_aggregates(column_name: str, inferred_data_type: str) -> tuple[dict[str, Any], Any]:
    """Return one column as ``(statistics aggregates, value to count distinct)``.

    NULL, empty and whitespace-only values are not conflated. Values that do not
    convert to the inferred type do not fail the profile: they are excluded from
    min/max and reported in ``invalid_typed_value_count``. The distinct value is
    NULL unless the raw value is valid; it is counted by ``count_distinct_values``
    because that shuffles and is batched on its own.
    """
    from pyspark.sql import functions as F

    kind = inferred_data_type.upper()
    raw = _quoted_column(column_name, F)
    text = raw.cast("string")
    non_null = raw.isNotNull()
    empty = non_null & (F.trim(text) == "")
    valid = non_null & ~empty
    cast_type = {
        "INTEGER": "bigint",
        "DECIMAL": "decimal(38, 10)",
        "BOOLEAN": "boolean",
        "DATE": "date",
        "TIMESTAMP": "timestamp",
    }.get(kind)
    if kind == "DATE":
        typed = _parse_date(raw, F)
    elif cast_type:
        # try_cast yields NULL for a bad value even when ANSI mode is on.
        typed = F.expr(f"try_cast(`{column_name.replace('`', '``')}` as {cast_type})")
    else:
        typed = None
    statistics = {
        "null_count": F.sum(F.when(~non_null, 1).otherwise(0)),
        "empty_count": F.sum(F.when(empty, 1).otherwise(0)),
    }
    if typed is not None:
        statistics["invalid_typed_value_count"] = F.sum(
            F.when(valid & typed.isNull(), 1).otherwise(0)
        )
    if kind in {"STRING", "UNKNOWN"}:
        statistics.update(
            min_length=F.min(F.when(valid, F.length(text))),
            max_length=F.max(F.when(valid, F.length(text))),
            avg_length=F.avg(F.when(valid, F.length(text))),
        )
    if kind in {"INTEGER", "DECIMAL", "DATE", "TIMESTAMP"}:
        comparable = valid & typed.isNotNull()
        min_value = F.min(F.when(comparable, typed))
        max_value = F.max(F.when(comparable, typed))
        if kind == "DECIMAL":
            def decimal_text(value: Any) -> Any:
                rendered = F.regexp_replace(value.cast("string"), r"\.0+$", "")
                rendered = F.when(
                    F.instr(rendered, ".") == 0, F.concat(rendered, F.lit(".00"))
                ).when(
                    F.length(F.regexp_extract(rendered, r"\.(\d+)$", 1)) == 1,
                    F.concat(rendered, F.lit("0")),
                ).otherwise(rendered)
                return rendered

            min_value, max_value = decimal_text(min_value), decimal_text(max_value)
        else:
            min_value, max_value = min_value.cast("string"), max_value.cast("string")
        statistics.update(min_value=min_value, max_value=max_value)
    return statistics, F.when(valid, text)


def collect_statistics(dataframe: Any, groups: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Evaluate the statistics of several columns in one query (one Spark action).

    Each result holds its group's values and the ``total_count`` of the query.
    """
    from pyspark.sql import functions as F

    row = dataframe.agg(F.count(F.lit(1)).alias("total_count"), *[
        expression.alias(f"g{index}__{name}")
        for index, group in enumerate(groups)
        for name, expression in group.items()
    ]).collect()[0]
    return [
        {"total_count": row["total_count"],
         **{name: row[f"g{index}__{name}"] for name in group}}
        for index, group in enumerate(groups)
    ]


def count_distinct_values(dataframe: Any, values: list[Any]) -> list[int]:
    """Exact number of distinct non-NULL results of each expression, in one query.

    Each row becomes ``(column_index, value)`` pairs, so the shuffle carries narrow
    rows. Several ``countDistinct`` in one ``agg`` would instead expand every row
    into one wide row per column.
    """
    from pyspark.sql import functions as F

    pairs = F.array(*[
        F.struct(F.lit(index).alias("column_index"), value.alias("value"))
        for index, value in enumerate(values)
    ])
    rows = (dataframe.select(F.inline(pairs))
            .where(F.col("value").isNotNull())
            .distinct()
            .groupBy("column_index").count()
            .collect())
    found = {row["column_index"]: row["count"] for row in rows}
    # A column without a single valid value has no pair left: its count is zero.
    return [int(found.get(index, 0)) for index in range(len(values))]


def assemble_profile(
    stats: dict[str, Any],
    column_name: str,
    inferred_data_type: str,
    batch_id: str,
    file_id: str,
    schema_id: str,
    column_position: int,
    profiled_at: Any,
) -> dict[str, Any]:
    """Turn one column's aggregation results into its profile record."""
    stats = {**_NOT_APPLICABLE, **stats}
    record = _build_profile_record(
        stats, column_name, inferred_data_type.upper(), batch_id, file_id, schema_id,
        column_position, profiled_at,
    )
    # Not a basic statistic; profiling_conformance stores it as type_invalid_count.
    record["invalid_typed_value_count"] = int(stats["invalid_typed_value_count"] or 0)
    return record


def profile_column(
    dataframe: Any,
    column_name: str,
    inferred_data_type: str,
    batch_id: str,
    file_id: str,
    schema_id: str,
    column_position: int,
    profiled_at: Any,
) -> dict[str, Any]:
    """Profile a single column. The runner batches the same aggregates over many."""
    statistics, value = column_aggregates(column_name, inferred_data_type)
    [stats] = collect_statistics(dataframe, [statistics])
    [distinct_count] = count_distinct_values(dataframe, [value])
    return assemble_profile(
        {**stats, "distinct_count": distinct_count}, column_name, inferred_data_type,
        batch_id, file_id, schema_id, column_position, profiled_at,
    )
