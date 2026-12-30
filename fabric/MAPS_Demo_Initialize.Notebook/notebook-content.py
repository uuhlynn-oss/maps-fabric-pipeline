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

customer_name = "Demo"
customer_id = "demo"
ingest_date = "2026-09-15"
batch_id = "demo-001"
file_name = "sample.csv"

# CELL ********************

import re
import notebookutils

for name, value in {
    "customer_name": customer_name,
    "customer_id": customer_id,
    "ingest_date": ingest_date,
    "batch_id": batch_id,
}.items():
    if not re.fullmatch(r"[A-Za-z0-9_-]+", value):
        raise ValueError(f"Invalid demo path component: {name}")
if file_name != "sample.csv":
    raise ValueError("The public demo initializer only accepts sample.csv")

for lakehouse, schema in (
    ("LH_MAPS_META", "schema_registry"),
    ("LH_MAPS_META", "profiling"),
    ("LH_MAPS_SILVER", "candidate"),
):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {lakehouse}.{schema}")

directory = (
    f"Files/landing/ingest_date={ingest_date}/batch_id={batch_id}"
    f"/customer_id={customer_id}/customer_name={customer_name}"
)
path = f"{directory}/{file_name}"
sample = (
    "customer_code,signup_date,balance\n"
    "000123,2026-01-10,12.50\n"
    "000124,2026-01-11,0.00\n"
    "000125,2026-01-12,\n"
)
notebookutils.fs.mkdirs(directory)
if notebookutils.fs.exists(path):
    if notebookutils.fs.head(path, 4096) != sample:
        raise RuntimeError("Demo input exists with different content; choose a new batch_id")
elif not notebookutils.fs.put(path, sample, False):
    raise OSError("Unable to create demo input")
print(f"Demo input is ready: {path}")
