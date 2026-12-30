"""Technical DQ runtime configuration and versioned catalog locations."""

from csv import DictReader
import json
from pathlib import Path

RULE_SET_VERSION = "technical-1.2.0"
CLEANSING_SET_VERSION = "cleansing-1.1.0"
# Run history and check results are metadata tables in LH_MAPS_META.dbo.
DQ_RUN_HISTORY_TABLE = "LH_MAPS_META.dbo.dq_run_history"
# Rule aggregates of one run attempt: file-level rule counts and per-column semantic counts.
DQ_CHECK_RESULT_TABLE = "LH_MAPS_META.dbo.dq_check_result"
# Semantic format rules: per-row initial/cleansing/recheck outcome.
DQ_SEMANTIC_DETAIL_TABLE = "LH_MAPS_META.dbo.dq_semantic_detail"
# DQ publishes passing rows to a per-file candidate table. It never writes Silver:
# the separate ``silver_load`` notebook promotes candidate rows to Silver.
CANDIDATE_LAKEHOUSE_NAME = "LH_MAPS_SILVER"
CANDIDATE_SCHEMA = "candidate"
CANDIDATE_TABLE_PREFIX = "candidate_file_"
# ``dq_run_history.publish_status`` value meaning the candidate table holds this run's rows.
CANDIDATE_PUBLISHED = "CANDIDATE_PUBLISHED"
# CANDIDATE_PUBLISHED means candidate AND quarantine were written and verified.
NOT_PUBLISHED = "NOT_PUBLISHED"
PUBLISHING = "PUBLISHING"
PUBLISH_INCOMPLETE = "PUBLISH_INCOMPLETE"
# Rows that finally fail a semantic rule: one shared table, keys only.
QUARANTINE_SCHEMA = "quarantine"
QUARANTINE_TABLE = f"{CANDIDATE_LAKEHOUSE_NAME}.{QUARANTINE_SCHEMA}.dq_quarantine"

CATALOG_DIR = Path(__file__).with_name("rules")


def load_catalog(filename: str) -> list[dict[str, str]]:
    """Read a versioned CSV definition shipped with the DQ module."""
    path = CATALOG_DIR / filename
    with path.open(encoding="utf-8-sig", newline="") as stream:
        rows = list(DictReader(stream))
    if not rows:
        raise ValueError(f"DQ definition catalog is empty: {path}")
    return rows


def load_technical_rules() -> list[dict[str, str]]:
    rows = load_catalog("technical_dq_rule_def.csv")
    if {row["rule_set_version"] for row in rows} != {RULE_SET_VERSION}:
        raise ValueError("Technical DQ catalog version does not match runtime version")
    for row in rows:
        _validate_json_fields(row, ("target_selector_json", "rule_parameters_json"))
        if row["rule_type"] != "TECHNICAL":
            raise ValueError(f"Unsupported rule_type: {row['rule_type']}")
        if row["severity"] not in {"INFO", "WARN", "ERROR", "FATAL"}:
            raise ValueError(f"Unsupported severity: {row['severity']}")
        if row["disposition"] not in {"KEEP", "FLAG", "QUARANTINE", "FAIL_RUN"}:
            raise ValueError(f"Unsupported disposition: {row['disposition']}")
        semantic = json.loads(row["target_selector_json"]).get("type") == "SEMANTIC_TYPE"
        expected = ("ERROR", "QUARANTINE") if semantic else ("WARN", "FLAG")
        if (row["severity"], row["disposition"]) != expected:
            raise ValueError(
                f"{row['rule_id']} must be {expected[0]} + {expected[1]}: only semantic "
                "rules quarantine rows"
            )
    return rows


def load_cleansing_rules() -> list[dict[str, str]]:
    rows = load_catalog("technical_cleansing_rule_def.csv")
    if {row["cleansing_set_version"] for row in rows} != {CLEANSING_SET_VERSION}:
        raise ValueError("Cleansing catalog version does not match runtime version")
    for row in rows:
        _validate_json_fields(row, ("target_selector_json", "rule_parameters_json"))
    return rows


def _validate_json_fields(row: dict[str, str], field_names: tuple[str, ...]) -> None:
    for field_name in field_names:
        try:
            json.loads(row[field_name])
        except (KeyError, json.JSONDecodeError) as exc:
            raise ValueError(f"Invalid {field_name} in DQ rule {row.get('rule_id')}") from exc
