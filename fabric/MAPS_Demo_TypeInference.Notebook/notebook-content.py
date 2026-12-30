# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "1b125112-cbd1-53d0-8de5-e6adec4e6771",
# META       "default_lakehouse_name": "LH_MAPS_Bronze",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000",
# META       "known_lakehouses": [
# META         {
# META           "id": "1b125112-cbd1-53d0-8de5-e6adec4e6771"
# META         },
# META         {
# META           "id": "d1e94455-bea7-55d6-a395-ad82de1958aa"
# META         },
# META         {
# META           "id": "8c6adfe6-d8fa-5f7a-8bfd-d2bb67de49ef"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# Cell 1. Parameters

# PARAMETERS CELL ********************

batch_id = ""
file_id = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 2. Built-in Resources 및 Import

# CELL ********************

import os
import sys
from pyspark.sql import functions as F

resource_base = notebookutils.nbResPath
if callable(resource_base):
    resource_base = resource_base()

builtin_resource_root = os.path.join(resource_base, "builtin")
required_resources = [
    "common/config.py",
    "type_inference/inference_config.py",
    "type_inference/inference_rules.py",
    "type_inference/inference_repository.py",
    "type_inference/inference_reader.py",
    "type_inference/inference_runner.py",
    "type_inference/inference_json_writer.py",
    "type_inference/display_type_rules.py",
    "semantic/__init__.py",
    "semantic/semantic_config.py",
    "semantic/semantic_detection.py",
]
missing_resources = [
    path for path in required_resources
    if not os.path.isfile(os.path.join(builtin_resource_root, path))
]
if missing_resources:
    raise FileNotFoundError(
        "Type Inference Built-in Resources가 누락되었습니다: "
        + ", ".join(missing_resources)
    )

if builtin_resource_root in sys.path:
    sys.path.remove(builtin_resource_root)
sys.path.insert(0, builtin_resource_root)

from common.config import (
    BRONZE_TABLE_PREFIX,
    BRONZE_LAKEHOUSE_NAME,
    BRONZE_SCHEMA,
    BRONZE_FILE_ID_COLUMN,
    BRONZE_BATCH_ID_COLUMN,
    META_LAKEHOUSE_NAME,
    SCHEMA_REGISTRY_SCHEMA,
    FILE_SCHEMA_MAPPING_TABLE,
    SCHEMA_DEFINITION_TABLE,
)
from type_inference.inference_runner import infer_file_types
from type_inference.inference_reader import get_file_type_inference
from type_inference.inference_json_writer import write_file_schema_json

print(f"MAPS Type Inference Built-in Resources loaded: {builtin_resource_root}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 3. Parameter 검증

# CELL ********************

for parameter_name, parameter_value in {
    "batch_id": batch_id,
    "file_id": file_id,
}.items():
    if not parameter_value or not parameter_value.strip():
        raise ValueError(f"{parameter_name} 파라미터가 필요합니다.")

batch_id = batch_id.strip()
file_id = file_id.strip()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 4. Meta Namespace 및 Schema 조회

# CELL ********************

spark.sql(
    f"CREATE SCHEMA IF NOT EXISTS {META_LAKEHOUSE_NAME}.{SCHEMA_REGISTRY_SCHEMA}"
)

mapping_rows = (
    spark.table(FILE_SCHEMA_MAPPING_TABLE)
    .filter(F.col("file_id") == file_id)
    .select("schema_id")
    .limit(2)
    .collect()
)
if len(mapping_rows) != 1:
    raise ValueError(f"File-Schema Mapping 조회 결과가 유일하지 않습니다: {file_id}")
schema_id = mapping_rows[0]["schema_id"]

schema_rows = (
    spark.table(SCHEMA_DEFINITION_TABLE)
    .filter(F.col("schema_id") == schema_id)
    .orderBy("column_position")
    .collect()
)
if not schema_rows:
    raise ValueError(f"Schema Definition이 없습니다: {schema_id}")
schema_info = [
    {
        "column_position": row["column_position"],
        "column_name": row["column_name"],
        "source_data_type": row["source_data_type"],
        "nullable": row["nullable"],
    }
    for row in schema_rows
]
schema_hashes = {row["schema_hash"] for row in schema_rows}
schema_counts = {row["column_count"] for row in schema_rows}
if len(schema_hashes) != 1 or len(schema_counts) != 1:
    raise ValueError(f"Schema Definition metadata is inconsistent: {schema_id}")
schema_hash = next(iter(schema_hashes))
if next(iter(schema_counts)) != len(schema_info):
    raise ValueError(f"Schema Definition column count mismatch: {schema_id}")

print(f"batch_id: {batch_id}")
print(f"file_id: {file_id}")
print(f"schema_id: {schema_id}")
print(f"column_count: {len(schema_info)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 5. Bronze 데이터 조회

# CELL ********************

bronze_table_name = BRONZE_TABLE_PREFIX + file_id.replace("-", "")
bronze_table_identifier = f"`{BRONZE_LAKEHOUSE_NAME}`.`{BRONZE_SCHEMA}`.`{bronze_table_name}`"

if not spark.catalog.tableExists(bronze_table_identifier):
    raise ValueError(f"Bronze Table을 찾을 수 없습니다: {bronze_table_identifier}")

bronze_df = (
    spark.table(bronze_table_identifier)
    .filter(F.col(BRONZE_FILE_ID_COLUMN) == file_id)
    .filter(F.col(BRONZE_BATCH_ID_COLUMN) == batch_id)
)

if bronze_df.limit(1).count() == 0:
    raise ValueError(f"Bronze 데이터가 없습니다: {file_id}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 6. 타입 추론 및 Delta 저장

# CELL ********************

inference_result_df = infer_file_types(
    spark=spark,
    bronze_df=bronze_df,
    batch_id=batch_id,
    file_id=file_id,
    schema_id=schema_id,
    schema_info=schema_info,
    persist=True,
)

display(inference_result_df.orderBy("column_position"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 7. 저장 결과 재조회 및 검증

# CELL ********************

stored_result_df = get_file_type_inference(
    spark=spark,
    batch_id=batch_id,
    file_id=file_id,
)

stored_rows = [row.asDict(recursive=True) for row in stored_result_df.collect()]

stored_count = len(stored_rows)
if stored_count != len(schema_info):
    raise ValueError(
        "File Type Inference 저장 결과 컬럼 수 불일치: "
        f"expected={len(schema_info)}, actual={stored_count}"
    )

display(stored_result_df)
json_path = write_file_schema_json(
    batch_id=batch_id,
    file_id=file_id,
    schema_id=schema_id,
    schema_hash=schema_hash,
    schema_info=schema_info,
    inference_results=stored_rows,
)
print(f"File Schema JSON: {json_path}")
print("Type Inference 완료")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
