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

pipeline_run_id = ""
batch_id = ""
file_id = ""
dq_run_id = ""
attempt_no = 0
run_kind = "INITIAL"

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
    "dq/__init__.py",
    "dq/dq_config.py",
    "dq/technical_rules.py",
    "dq/dq_runner.py",
    "dq/spark_worker_functions.py",
    "dq/dq_repository.py",
    "dq/dq_orchestrator.py",
    "dq/rules/technical_dq_rule_def.csv",
    "dq/rules/technical_cleansing_rule_def.csv",
    "dq/dq_identity.py",
    "dq/dq_quarantine.py",
    "dq/semantic_dq.py",
    "semantic/__init__.py",
    "semantic/semantic_config.py",
    "semantic/semantic_expressions.py",
]
missing_resources = [
    path for path in required_resources
    if not os.path.isfile(os.path.join(builtin_resource_root, path))
]
if missing_resources:
    raise FileNotFoundError("DQ Built-in Resources가 누락되었습니다: " + ", ".join(missing_resources))
if builtin_resource_root in sys.path:
    sys.path.remove(builtin_resource_root)
sys.path.insert(0, builtin_resource_root)

from common.config import (
    BRONZE_BATCH_ID_COLUMN,
    BRONZE_FILE_ID_COLUMN,
    BRONZE_LAKEHOUSE_NAME,
    BRONZE_SCHEMA,
    BRONZE_TABLE_PREFIX,
    FILE_SCHEMA_MAPPING_TABLE,
    FILE_TYPE_INFERENCE_TABLE,
    META_LAKEHOUSE_NAME,
    SCHEMA_DEFINITION_TABLE,
)
from dq import dq_config
from dq.dq_identity import (
    can_reuse_publication,
    compute_dq_run_id,
    latest_attempt,
    select_semantic_targets,
)
from dq.dq_quarantine import attempt_rows
from dq.dq_orchestrator import run_file_dq
from dq.dq_repository import read_pinned_table

print(f"MAPS Technical DQ Built-in Resources loaded: {builtin_resource_root}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 3. Parameter 검증 및 범위 설정

# CELL ********************

for parameter_name, parameter_value in {
    "pipeline_run_id": pipeline_run_id,
    "batch_id": batch_id,
    "file_id": file_id,
}.items():
    if not isinstance(parameter_value, str) or not parameter_value.strip():
        raise ValueError(f"{parameter_name} 파라미터가 필요합니다.")
pipeline_run_id = pipeline_run_id.strip()
batch_id = batch_id.strip()
file_id = file_id.strip()
if not all(character.isalnum() or character in "-_" for character in file_id):
    raise ValueError("file_id에는 영문자, 숫자, 하이픈, 밑줄만 사용할 수 있습니다.")
if not isinstance(attempt_no, int) or attempt_no < 0:
    raise ValueError("attempt_no는 0 또는 양의 정수여야 합니다.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 4. Schema와 Type Inference 결과 조회

# CELL ********************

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
inference_rows = [
    row.asDict(recursive=True)
    for row in (
        spark.table(FILE_TYPE_INFERENCE_TABLE)
        .filter((F.col("batch_id") == batch_id) & (F.col("file_id") == file_id))
        .collect()
    )
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 5. Bronze 파일 범위 처리 및 Candidate·Quarantine 게시 (Silver는 만들지 않는다)

# CELL ********************

bronze_table_name = BRONZE_TABLE_PREFIX + file_id.replace("-", "")
bronze_table_identifier = f"`{BRONZE_LAKEHOUSE_NAME}`.`{BRONZE_SCHEMA}`.`{bronze_table_name}`"
if not spark.catalog.tableExists(bronze_table_identifier):
    raise ValueError(f"Bronze Table을 찾을 수 없습니다: {bronze_table_identifier}")
# 재계산이 일어나도 같은 입력을 읽도록 Delta 버전을 고정한다.
bronze_df, bronze_version = read_pinned_table(spark, bronze_table_identifier)

semantic_targets = select_semantic_targets(schema_info, inference_rows, schema_id)
computed_dq_run_id = compute_dq_run_id(batch_id, file_id, semantic_targets)
if dq_run_id and dq_run_id.strip() and dq_run_id.strip() != computed_dq_run_id:
    raise ValueError("dq_run_id가 file/batch/rule/cleansing 버전·의미 타입 판정 계약과 일치하지 않습니다.")
dq_run_id = computed_dq_run_id

history_table = dq_config.DQ_RUN_HISTORY_TABLE
file_history = []
if spark.catalog.tableExists(history_table):
    file_history = [
        row.asDict(recursive=True)
        for row in spark.table(history_table).filter(F.col("file_id") == file_id).collect()
    ]
previous_attempts = [row for row in file_history if row["dq_run_id"] == dq_run_id]
candidate_identifier = (
    f"{dq_config.CANDIDATE_LAKEHOUSE_NAME}.{dq_config.CANDIDATE_SCHEMA}."
    f"{dq_config.CANDIDATE_TABLE_PREFIX}{file_id.replace('-', '')}"
)
# 재사용 조건: 이 파일의 가장 최근 시도가 같은 논리 실행의 완료된 게시이고,
# Candidate와 그 시도의 Quarantine이 이력의 건수와 일치한다. 빈 테이블에는 run ID가 없어 건수도 본다.
latest = latest_attempt(file_history)
candidate_run_ids = candidate_count = quarantine_count = None
if latest is not None and spark.catalog.tableExists(candidate_identifier):
    candidate_df = spark.table(candidate_identifier)
    candidate_run_ids = {
        row[0] for row in candidate_df.select("__maps_dq_run_id").distinct().collect()
    }
    candidate_count = candidate_df.count()
if latest is not None and spark.catalog.tableExists(dq_config.QUARANTINE_TABLE):
    quarantine_count = attempt_rows(
        spark, file_id=file_id, batch_id=latest["source_batch_id"],
        dq_run_id=latest["dq_run_id"], attempt_no=latest["attempt_no"],
    ).count()
if (
    latest is not None
    and latest["source_batch_id"] == batch_id
    and can_reuse_publication(
        file_history, dq_run_id, candidate_run_ids, candidate_count, quarantine_count
    )
):
    print(f"이미 게시된 Candidate·Quarantine을 재사용합니다: dq_run_id={dq_run_id}")
else:
    attempt_no = attempt_no or (max((row["attempt_no"] for row in previous_attempts), default=0) + 1)
    if previous_attempts and run_kind == "INITIAL":
        run_kind = "RETRY"
    result = run_file_dq(
        spark=spark,
        bronze_df=bronze_df,
        pipeline_run_id=pipeline_run_id,
        dq_run_id=dq_run_id,
        attempt_no=attempt_no,
        file_id=file_id,
        batch_id=batch_id,
        schema_id=schema_id,
        schema_columns=schema_info,
        inference_rows=inference_rows,
        run_kind=run_kind,
    )
    # 원본·정제 값에는 이메일·전화번호·생년월일이 있으므로 화면과 로그에는 건수만 남긴다.
    for item in result["semantic_results"]:
        print(
            f"column_position={item['column_position']}, rule={item['rule_id']}, "
            f"evaluated={item['evaluated_count']}, initial_fail={item['initial_fail_count']}, "
            f"cleansed_pass={item['cleansed_pass_count']}, final_fail={item['final_fail_count']}"
        )
    print(
        f"Technical DQ 완료: dq_run_id={dq_run_id}, attempt_no={attempt_no}, "
        f"bronze_version={bronze_version}, "
        f"candidate={result['table_name']}, quarantine={result['quarantine_table_name']}, "
        f"counts={result['counts']}. "
        "Silver는 별도 silver_load 노트북으로 적재한다."
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
