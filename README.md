# MAPS Fabric Schema Registration

Selected schema extraction, fingerprinting, and registration code from the MAPS Fabric team project. This snapshot uses example settings and excludes workspace configuration and project data.

## Run the unit tests

Use Python 3.11.

```shell
python -m unittest discover -s tests -p "test_schema_*.py" -v
```

The tests use Python fixtures and simulate registration writes. Running registration against a live Delta table requires PySpark, a Delta-enabled Spark session, and a configured schema definition table.
