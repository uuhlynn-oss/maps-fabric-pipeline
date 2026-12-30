"""Shared MAPS table and column configuration.

Notebook default Lakehouse: LH_MAPS_Bronze. Schema metadata is stored in LH_MAPS_META.schema_registry.
Cross-Lakehouse table names use the three-part Lakehouse.schema.table form.
"""

META_LAKEHOUSE_NAME = "LH_MAPS_META"
BRONZE_LAKEHOUSE_NAME = "LH_MAPS_Bronze"
BRONZE_SCHEMA = "dbo"
SILVER_LAKEHOUSE_NAME = "LH_MAPS_SILVER"

BRONZE_TABLE_PREFIX = "bronze_file_"
BRONZE_FILE_ID_COLUMN = "__maps_meta_file_id"
BRONZE_BATCH_ID_COLUMN = "__maps_meta_batch_id"
SYSTEM_COLUMN_PREFIX = "__maps_meta_"

SCHEMA_REGISTRY_SCHEMA = "schema_registry"
SCHEMA_DEFINITION_TABLE = f"{META_LAKEHOUSE_NAME}.{SCHEMA_REGISTRY_SCHEMA}.schema_definition"
FILE_SCHEMA_MAPPING_TABLE = f"{META_LAKEHOUSE_NAME}.{SCHEMA_REGISTRY_SCHEMA}.file_schema_mapping"
FILE_TYPE_INFERENCE_TABLE = f"{META_LAKEHOUSE_NAME}.{SCHEMA_REGISTRY_SCHEMA}.file_type_inference"
CANONICAL_TABLE = f"{SILVER_LAKEHOUSE_NAME}.dbo.canonical_staging"

import notebookutils

_workspace_id = notebookutils.runtime.context["currentWorkspaceId"]
FILE_SCHEMA_JSON_BASE_PATH = (
    f"abfss://{_workspace_id}@onelake.dfs.fabric.microsoft.com/"
    f"{META_LAKEHOUSE_NAME}.Lakehouse/Files/schemas"
)
