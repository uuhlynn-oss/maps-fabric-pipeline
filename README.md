# MAPS Fabric Data Pipeline

A metadata-driven data migration pipeline from the MAPS team project on Microsoft Fabric. This repository includes schema registration code with local unit tests and a Fabric Git demo that takes one synthetic CSV through Bronze ingestion, type inference, profiling, and data quality checks.

| Path | What to explore | Verification |
|---|---|---|
| [Schema registration](src/data_pipeline/schema_management) | Schema extraction, fingerprinting, and retry handling | 9 unit tests passed on Python 3.11.9. Delta writes are simulated. |
| [Fabric Git demo](fabric) | Pipeline, initialization notebook, processing notebooks, and lakehouses | Definitions checked locally. Fabric Git sync and pipeline execution are pending. |

## Fabric Git demo

The `fabric/` folder contains `PL_MAPS_DEMO`, six notebooks with their built-in resources, and the Bronze, metadata, and candidate-output lakehouses. Connect an empty Fabric workspace with a Fabric capacity to this repository's `main` branch and select `/fabric` as the Git folder. Use **Update from Git** to import the items.

1. Check that the six pipeline activities resolve to the imported notebooks. The definitions use same-workspace logical references.
2. Check that each notebook has `LH_MAPS_Bronze` as its default lakehouse and can reach `LH_MAPS_META` and `LH_MAPS_SILVER`. If Fabric leaves a binding unresolved, select the corresponding imported item in the workspace before running.
3. Run `PL_MAPS_DEMO` with its default parameters. The initializer creates a three-row synthetic CSV in Bronze Files and creates the schemas used by later stages. It reuses an identical input and stops if the same path already holds different content.
4. Check the six activity statuses and follow the same file ID through the Bronze table, schema mapping, inferred types, column profiles, and DQ results. The last activity uses the development DQ notebook and publishes candidate data. Silver loading and later stages are outside this demo.

```text
Initialize_Demo → Bronze_Load → schema_management
    → type_inference → Profiling → Technical_dq
```

The demo uses Fabric Spark and Delta Lake. The demo includes workspace-local logical references and generates its own sample CSV.

## Run the unit tests

Use Python 3.11 and run this command from the repository root.

```shell
python -m unittest discover -s tests -p "test_schema_*.py" -v
```

The two test files contain nine cases. They cover schema extraction, fingerprint rules, reuse of an existing schema ID, and simulated concurrent registration requests. The tests use Python fixtures and simulated writes. Live registration requires PySpark, a Delta-enabled Spark session, and a configured schema definition table.

## Source layout

| Path | Purpose |
|---|---|
| `src/data_pipeline/schema_management/schema_extractor.py` | Extract business columns and their original positions |
| `src/data_pipeline/schema_management/schema_hasher.py` | Build a fingerprint from column positions, names, and source types |
| `src/data_pipeline/schema_management/schema_repository.py` | Reuse existing schema definitions and handle registration retries |
| `src/data_pipeline/common/config.py` | Provide example configuration for the published component |
| `tests/` | Verify extraction, fingerprinting, and simulated registration behavior |

## Project documentation

- [MAPS Fabric project overview](https://github.com/uuhlynn-oss/uuhlynn-oss/blob/main/projects/maps-fabric.md)
- [Metadata-driven pipeline architecture](https://github.com/uuhlynn-oss/uuhlynn-oss/blob/main/case-studies/maps-fabric/metadata-driven-architecture.md)
- [PySpark profiling optimization](https://github.com/uuhlynn-oss/uuhlynn-oss/blob/main/case-studies/maps-fabric/pyspark-profiling-optimization.md)
