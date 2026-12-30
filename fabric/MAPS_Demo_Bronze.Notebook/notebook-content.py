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

# PARAMETERS CELL ********************

customer_name = ""
customer_id = ""
ingest_date = ""
batch_id = ""
pipeline_run_id = ""
# 웹 백엔드가 발급한 파일 목록(JSON): [{"file_id": "<uuid>", "file_name": "a.csv"}, ...] (.csv/.txt/.xlsx/.json)
files = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import os
import sys

resource_base = notebookutils.nbResPath
if callable(resource_base):
    resource_base = resource_base()

builtin_resource_root = os.path.join(resource_base, "builtin")
ingest_module_path = os.path.join(
    builtin_resource_root, "bronze_load", "ingest.py"
)
if not os.path.isfile(ingest_module_path):
    raise FileNotFoundError(
        "Bronze 적재 리소스를 찾을 수 없습니다: "
        f"{ingest_module_path}. Notebook의 built-in Resources 동기화 상태를 확인하세요."
    )
if builtin_resource_root not in sys.path:
    sys.path.insert(0, builtin_resource_root)

from bronze_load.ingest import ingest_batch_files

result = ingest_batch_files(
    spark=spark,
    notebookutils=notebookutils,
    customer_name=customer_name,
    customer_id=customer_id,
    ingest_date=ingest_date,
    batch_id=batch_id,
    pipeline_run_id=pipeline_run_id,
    files=files,
)
display(result)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json

# ingest_batch_files는 웹 백엔드가 전달한 file_id를 변경 없이 결과로 반환한다.
file_ids = [item["file_id"] for item in result]

if not file_ids:
    raise ValueError("Bronze 적재 결과에서 file_id를 찾을 수 없습니다.")

notebookutils.notebook.exit(
    json.dumps(
        {
            "file_ids": file_ids,
            "file_count": len(file_ids),
        },
        ensure_ascii=False,
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
