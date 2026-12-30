import sys
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import ModuleType, SimpleNamespace
from uuid import uuid5
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "data_pipeline"))


class _SparkType:
    def __init__(self, *args, **kwargs):
        pass


class _SparkField:
    def __init__(self, name, *_args):
        self.name = name


class _SparkSchema:
    def __init__(self, fields):
        self.fields = fields


class _Column:
    def __init__(self, name):
        self.name = name

    def __eq__(self, value):
        return self.name, value


def _load_repository_module():
    functions = ModuleType("pyspark.sql.functions")
    functions.col = _Column
    types = ModuleType("pyspark.sql.types")
    for name in (
        "BooleanType",
        "IntegerType",
        "StringType",
        "TimestampType",
    ):
        setattr(types, name, _SparkType)
    types.StructField = _SparkField
    types.StructType = _SparkSchema
    sql = ModuleType("pyspark.sql")
    sql.functions = functions
    sql.types = types
    pyspark = ModuleType("pyspark")
    pyspark.sql = sql
    with patch.dict(
        sys.modules,
        {
            "pyspark": pyspark,
            "pyspark.sql": sql,
            "pyspark.sql.functions": functions,
            "pyspark.sql.types": types,
        },
    ):
        from schema_management import schema_repository

    return schema_repository


repository = _load_repository_module()
from schema_management.schema_hasher import generate_schema_hash


SCHEMA = [
    {
        "column_position": 1,
        "column_name": "customer_id",
        "source_data_type": "string",
        "nullable": False,
    },
    {
        "column_position": 2,
        "column_name": "customer_name",
        "source_data_type": "string",
        "nullable": True,
    },
]


class _Frame:
    def __init__(self, spark, rows, predicate=None, projection=None, unique=False):
        self.spark = spark
        self.rows = rows
        self.predicate = predicate
        self.projection = projection
        self.unique = unique

    def filter(self, predicate):
        return _Frame(self.spark, self.rows, predicate, self.projection, self.unique)

    def select(self, column):
        return _Frame(self.spark, self.rows, self.predicate, column, self.unique)

    def distinct(self):
        return _Frame(self.spark, self.rows, self.predicate, self.projection, True)

    def limit(self, _count):
        return self

    def orderBy(self, _column):
        return self

    def collect(self):
        if (
            self.spark.read_barrier
            and self.projection == "schema_id"
            and not getattr(self.spark.thread_state, "initial_schema_read", False)
        ):
            self.spark.thread_state.initial_schema_read = True
            self.spark.read_barrier.wait(timeout=10)
        rows = self.rows
        if self.predicate:
            name, value = self.predicate
            rows = [row for row in rows if row.get(name) == value]
        if self.projection:
            rows = [{self.projection: row[self.projection]} for row in rows]
        if self.unique:
            rows = list({tuple(row.items()): row for row in rows}.values())
        return rows


class _Writer:
    def __init__(self, spark, rows):
        self.spark = spark
        self.rows = rows
        self.options = {}

    def format(self, _format):
        return self

    def mode(self, _mode):
        return self

    def option(self, name, value):
        self.options[name] = value
        return self

    def saveAsTable(self, _table):
        token = (self.options["txnAppId"], self.options["txnVersion"])
        with self.spark.lock:
            if token in self.spark.committed_transactions:
                raise RuntimeError("concurrent Delta transaction already committed")
            self.spark.committed_transactions.add(token)
            self.spark.rows.extend(self.rows)
            self.spark.write_options.append(dict(self.options))


class _DataFrame:
    def __init__(self, spark, rows):
        self.write = _Writer(spark, rows)


class _Spark:
    def __init__(self, rows=None, concurrent_readers=0):
        self.rows = list(rows or [])
        self.lock = threading.Lock()
        self.committed_transactions = set()
        self.write_options = []
        self.thread_state = threading.local()
        self.read_barrier = (
            threading.Barrier(concurrent_readers) if concurrent_readers else None
        )
        self.catalog = SimpleNamespace(tableExists=lambda _table: True)

    def table(self, _table):
        return _Frame(self, list(self.rows))

    def createDataFrame(self, rows, schema=None):
        if schema is not None:
            names = [field.name for field in schema.fields]
            rows = [dict(zip(names, row)) for row in rows]
        return _DataFrame(self, list(rows))


class SchemaRepositoryIdempotencyTests(unittest.TestCase):
    def setUp(self):
        self.schema_hash = generate_schema_hash(SCHEMA)

    def test_concurrent_registration_uses_one_id_and_one_physical_definition(self):
        worker_count = 8
        spark = _Spark(concurrent_readers=worker_count)

        with ThreadPoolExecutor(max_workers=worker_count) as pool:
            results = list(
                pool.map(
                    lambda _index: repository.get_or_create_schema(
                        spark, self.schema_hash, SCHEMA
                    ),
                    range(worker_count),
                )
            )

        schema_ids = {schema_id for schema_id, _is_new in results}
        self.assertEqual(len(schema_ids), 1)
        self.assertEqual(
            schema_ids,
            {str(uuid5(repository._SCHEMA_ID_NAMESPACE, self.schema_hash))},
        )
        self.assertEqual(len(spark.rows), len(SCHEMA))
        self.assertEqual(len(spark.committed_transactions), 1)
        self.assertEqual(
            {option["txnAppId"] for option in spark.write_options},
            {f"maps-schema-definition:{self.schema_hash}"},
        )
        self.assertEqual({option["txnVersion"] for option in spark.write_options}, {0})

    def test_existing_registered_id_remains_authoritative(self):
        existing_id = "legacy-schema-id"
        created_at = "2026-01-01T00:00:00"
        rows = [
            {
                "schema_id": existing_id,
                "schema_hash": self.schema_hash,
                "column_count": len(SCHEMA),
                **column,
                "created_at": created_at,
            }
            for column in SCHEMA
        ]
        spark = _Spark(rows)

        schema_id, is_new = repository.get_or_create_schema(
            spark, self.schema_hash, SCHEMA
        )

        self.assertEqual(schema_id, existing_id)
        self.assertFalse(is_new)
        self.assertFalse(spark.write_options)


if __name__ == "__main__":
    unittest.main()
