# MAPS Fabric · Schema Registration

Selected schema extraction, fingerprinting, and registration code from the MAPS data migration team project on Microsoft Fabric.

The published component extracts ordered business columns, identifies reusable schema definitions, and uses a stable ID and Delta transaction identity when retrying schema registration.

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

## Where this fits in MAPS

The Fabric pipeline loads files into Bronze, registers their schemas, infers data types, profiles columns, and runs data quality checks. This repository publishes the schema registration component. See the project documentation for the broader design and the recorded local PySpark benchmarks.

- [MAPS Fabric project overview](https://github.com/uuhlynn-oss/uuhlynn-oss/blob/main/projects/maps-fabric.md)
- [Metadata-driven pipeline architecture](https://github.com/uuhlynn-oss/uuhlynn-oss/blob/main/case-studies/maps-fabric/metadata-driven-architecture.md)
- [PySpark profiling optimization](https://github.com/uuhlynn-oss/uuhlynn-oss/blob/main/case-studies/maps-fabric/pyspark-profiling-optimization.md)
