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

# Cell 2. Built-in Resources 및 import

# CELL ********************

import os
import sys
from pyspark.sql import functions as F

resource_base = notebookutils.nbResPath
if callable(resource_base):
    resource_base = resource_base()
builtin_resource_root = os.path.join(resource_base, "builtin")
required_resources = [
    "profiling/__init__.py",
    "profiling/profiling_functions.py",
    "profiling/profiling_runner.py",
    "profiling/profiling_repository.py",
    "profiling/profiling_conformance.py",
    "profiling/profiling_distribution.py",
    "semantic/__init__.py",
    "semantic/semantic_config.py",
    "semantic/semantic_detection.py",
    "semantic/semantic_expressions.py",
]
missing_resources = [
    path for path in required_resources
    if not os.path.isfile(os.path.join(builtin_resource_root, path))
]
if missing_resources:
    raise FileNotFoundError(
        "Profiling Built-in Resources가 누락되었습니다: " + ", ".join(missing_resources)
    )
if builtin_resource_root in sys.path:
    sys.path.remove(builtin_resource_root)
sys.path.insert(0, builtin_resource_root)

from profiling.profiling_runner import (
    BRONZE_BATCH_ID_COLUMN,
    BRONZE_FILE_ID_COLUMN,
    BRONZE_LAKEHOUSE_NAME,
    BRONZE_SCHEMA,
    BRONZE_TABLE_PREFIX,
    run_profiling,
)
from profiling.profiling_repository import PROFILE_TABLE

print(f"MAPS Profiling Built-in Resources loaded: {builtin_resource_root}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 3. Parameter 검증 및 Bronze 조회

# CELL ********************

for parameter_name, parameter_value in {"batch_id": batch_id, "file_id": file_id}.items():
    if not isinstance(parameter_value, str) or not parameter_value.strip():
        raise ValueError(f"{parameter_name} 파라미터가 필요합니다.")
batch_id = batch_id.strip()
file_id = file_id.strip()
if not all(character.isalnum() or character in "-_" for character in file_id):
    raise ValueError("file_id에는 영문자, 숫자, 하이픈, 밑줄만 사용할 수 있습니다.")

bronze_table_name = BRONZE_TABLE_PREFIX + file_id.replace("-", "")
bronze_table_identifier = f"`{BRONZE_LAKEHOUSE_NAME}`.`{BRONZE_SCHEMA}`.`{bronze_table_name}`"
if not spark.catalog.tableExists(bronze_table_identifier):
    raise ValueError(f"Bronze Table을 찾을 수 없습니다: {bronze_table_identifier}")
bronze_df = spark.table(bronze_table_identifier)
for lineage_column in (BRONZE_BATCH_ID_COLUMN, BRONZE_FILE_ID_COLUMN):
    if lineage_column not in bronze_df.columns:
        raise ValueError(f"Bronze Table에 필수 lineage 컬럼이 없습니다: {lineage_column}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 4. 전체 컬럼 프로파일 및 단일 저장

# CELL ********************

spark.sql("CREATE SCHEMA IF NOT EXISTS LH_MAPS_META.profiling")
profile_records = run_profiling(
    spark=spark,
    bronze_df=bronze_df,
    batch_id=batch_id,
    file_id=file_id,
    persist=True,
    table_name=PROFILE_TABLE,
)

profile_result_df = (
    spark.table(PROFILE_TABLE)
    .filter(F.col("batch_id") == batch_id)
    .filter(F.col("file_id") == file_id)
)
# min/max can be raw personal values (e.g. a date of birth), so they are not shown.
# value_distribution holds observed values too.
display(
    profile_result_df.drop("min_value", "max_value", "value_distribution")
    .orderBy("column_position")
)
print(
    f"Profiling 완료: batch_id={batch_id}, file_id={file_id}, "
    f"columns={len(profile_records)}, table={PROFILE_TABLE}"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
