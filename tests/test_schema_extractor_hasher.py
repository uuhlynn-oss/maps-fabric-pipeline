import sys
from pathlib import Path

sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1] / "src" / "data_pipeline"),
)

import unittest
from types import SimpleNamespace

from schema_management.schema_extractor import extract_schema
from schema_management.schema_hasher import generate_schema_hash


class FakeDataType:
    def __init__(self, value):
        self.value = value

    def simpleString(self):
        return self.value


def field(name, data_type="string", nullable=True):
    return SimpleNamespace(
        name=name,
        dataType=FakeDataType(data_type),
        nullable=nullable,
    )


class SchemaExtractorTests(unittest.TestCase):
    def test_excludes_system_columns_and_preserves_business_order(self):
        dataframe = SimpleNamespace(
            schema=SimpleNamespace(
                fields=[
                    field("customer_id", "string"),
                    field("__maps_meta_file_id", "string"),
                    field("consultation_date", "string", False),
                ]
            )
        )

        result = extract_schema(dataframe)

        self.assertEqual(
            result,
            [
                {
                    "column_position": 1,
                    "column_name": "customer_id",
                    "source_data_type": "string",
                    "nullable": True,
                },
                {
                    "column_position": 2,
                    "column_name": "consultation_date",
                    "source_data_type": "string",
                    "nullable": False,
                },
            ],
        )

    def test_rejects_duplicate_case_insensitive_business_names(self):
        dataframe = SimpleNamespace(
            schema=SimpleNamespace(fields=[field("CustomerId"), field("customerid")])
        )
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            extract_schema(dataframe)

    def test_rejects_schema_without_business_columns(self):
        dataframe = SimpleNamespace(
            schema=SimpleNamespace(fields=[field("__maps_meta_file_id")])
        )
        with self.assertRaisesRegex(ValueError, "No business columns"):
            extract_schema(dataframe)


class SchemaHasherTests(unittest.TestCase):
    def setUp(self):
        self.schema = [
            {
                "column_position": 1,
                "column_name": "customer_id",
                "source_data_type": "string",
                "nullable": True,
            },
            {
                "column_position": 2,
                "column_name": "consultation_date",
                "source_data_type": "string",
                "nullable": False,
            },
        ]

    def test_hash_is_order_independent_for_input_sequence(self):
        self.assertEqual(
            generate_schema_hash(self.schema),
            generate_schema_hash(list(reversed(self.schema))),
        )

    def test_nullable_is_excluded_from_hash(self):
        changed = [dict(item) for item in self.schema]
        changed[0]["nullable"] = False
        changed[1]["nullable"] = True
        self.assertEqual(
            generate_schema_hash(self.schema),
            generate_schema_hash(changed),
        )

    def test_column_name_type_and_order_affect_hash(self):
        original = generate_schema_hash(self.schema)

        changed_name = [dict(item) for item in self.schema]
        changed_name[0]["column_name"] = "member_id"
        self.assertNotEqual(original, generate_schema_hash(changed_name))

        changed_type = [dict(item) for item in self.schema]
        changed_type[0]["source_data_type"] = "long"
        self.assertNotEqual(original, generate_schema_hash(changed_type))

        changed_order = [dict(item) for item in self.schema]
        changed_order[0]["column_position"] = 2
        changed_order[1]["column_position"] = 1
        self.assertNotEqual(original, generate_schema_hash(changed_order))

    def test_rejects_non_contiguous_positions(self):
        invalid = [dict(item) for item in self.schema]
        invalid[1]["column_position"] = 3
        with self.assertRaisesRegex(ValueError, "contiguous"):
            generate_schema_hash(invalid)


if __name__ == "__main__":
    unittest.main()
