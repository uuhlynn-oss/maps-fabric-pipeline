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
    "common/logging_utils.py",
    "schema_management/schema_extractor.py",
    "schema_management/schema_hasher.py",
    "schema_management/schema_repository.py",
    "schema_management/file_schema_repository.py",
]
missing_resources = [
    path for path in required_resources
    if not os.path.isfile(os.path.join(builtin_resource_root, path))
]
if missing_resources:
    raise FileNotFoundError(
        "Schema Management Built-in Resources가 누락되었습니다: "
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
    SCHEMA_DEFINITION_TABLE,
    FILE_SCHEMA_MAPPING_TABLE,
    META_LAKEHOUSE_NAME,
    SCHEMA_REGISTRY_SCHEMA,
)
from common.logging_utils import log_info, log_step
from schema_management.schema_extractor import extract_schema
from schema_management.schema_hasher import generate_schema_hash
from schema_management.schema_repository import get_or_create_schema
from schema_management.file_schema_repository import save_file_schema_mapping

# Ensure the metadata namespace exists in the non-default Meta Lakehouse.
spark.sql(
    f"CREATE SCHEMA IF NOT EXISTS `{META_LAKEHOUSE_NAME}`.`{SCHEMA_REGISTRY_SCHEMA}`"
)

print(f"MAPS Schema Management Built-in Resources loaded: {builtin_resource_root}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 3. Parameter 검증

# CELL ********************

log_step("Parameter Validation")
if not file_id or not file_id.strip():
    raise ValueError("file_id 파라미터가 필요합니다.")
file_id = file_id.strip()
log_info(f"Target file_id: {file_id}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 4. Bronze Table 조회

# CELL ********************

log_step("Bronze Table 조회")
bronze_table_name = BRONZE_TABLE_PREFIX + file_id.replace("-", "")
bronze_table_identifier = f"`{BRONZE_LAKEHOUSE_NAME}`.`{BRONZE_SCHEMA}`.`{bronze_table_name}`"

if not spark.catalog.tableExists(bronze_table_identifier):
    raise ValueError(f"Bronze Table을 찾을 수 없습니다: {bronze_table_identifier}")

bronze_df = spark.table(bronze_table_identifier)
file_exists = (
    bronze_df
    .filter(F.col(BRONZE_FILE_ID_COLUMN) == file_id)
    .limit(1)
    .count()
)
if file_exists == 0:
    raise ValueError(f"Bronze Table 내 file_id가 일치하지 않습니다: {file_id}")
log_info(f"Bronze Table: {bronze_table_identifier}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 5. Schema 추출

# CELL ********************

log_step("Schema 추출")
schema_info = extract_schema(bronze_df)
log_info(f"Column Count: {len(schema_info)}")
display(spark.createDataFrame(schema_info))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 6. Schema Hash 생성

# CELL ********************

log_step("Schema Hash 생성")
schema_hash = generate_schema_hash(schema_info)
log_info(f"Schema Hash: {schema_hash}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 7. Schema Definition 생성 또는 재사용

# CELL ********************

log_step("Schema Definition 저장")
schema_id, is_new_schema = get_or_create_schema(
    spark=spark,
    schema_hash=schema_hash,
    schema_info=schema_info,
)
log_info(f"Schema ID: {schema_id}")
log_info(f"New Schema: {is_new_schema}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 9. File-Schema Mapping 저장

# CELL ********************

log_step("File-Schema Mapping 저장")
save_file_schema_mapping(
    spark=spark,
    file_id=file_id,
    schema_id=schema_id,
    schema_hash=schema_hash,
)
log_info("File-Schema Mapping 저장 완료")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 10. 결과 검증

# CELL ********************

log_step("Schema Management 결과 검증")
schema_result = (
    spark.table(SCHEMA_DEFINITION_TABLE)
    .filter(F.col("schema_id") == schema_id)
    .orderBy("column_position")
)
mapping_result = (
    spark.table(FILE_SCHEMA_MAPPING_TABLE)
    .filter(F.col("file_id") == file_id)
)

if schema_result.count() != len(schema_info):
    raise ValueError("Schema Definition 컬럼 수 불일치")
if mapping_result.count() != 1:
    raise ValueError("File-Schema Mapping 검증 실패")

display(schema_result)
display(mapping_result)
log_info("Schema Management 완료")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
