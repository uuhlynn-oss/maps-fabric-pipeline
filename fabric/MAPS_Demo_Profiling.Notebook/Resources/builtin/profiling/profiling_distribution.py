"""Display badges, code and category candidates and their observed values.

A candidate is chosen from the metrics the profile already has, and only those
columns are read again to count their values. Values are stored only for columns
that pass the privacy rules below, so a column that might hold personal data has
no distribution. Nothing here validates codes or adds a DQ result.
Criteria: docs/profiling-display-types.md.
"""

from __future__ import annotations

import json
import re
from typing import Any

from .profiling_functions import _round_half_up

DISPLAY_RULE_VERSION = "display-1.0.0"

# The first three are decided by type inference (type_inference.display_type_rules).
URL = "URL"
URI = "URI"
IDENTIFIER_CANDIDATE = "IDENTIFIER_CANDIDATE"
CODE_CANDIDATE = "CODE_CANDIDATE"
CATEGORY_CANDIDATE = "CATEGORY_CANDIDATE"
INFERRED_DISPLAY_TYPES = (URL, URI, IDENTIFIER_CANDIDATE)
CANDIDATE_TYPES = (CODE_CANDIDATE, CATEGORY_CANDIDATE)
DISPLAY_TYPES = INFERRED_DISPLAY_TYPES + CANDIDATE_TYPES

# value_distribution_status. NULL means the column was never judged.
PROVIDED = "PROVIDED"
NOT_CANDIDATE = "NOT_CANDIDATE"
NO_VALID_VALUES = "NO_VALID_VALUES"
EXCLUDED_DISPLAY_TYPE = "EXCLUDED_DISPLAY_TYPE"
EXCLUDED_PERSONAL_DATA = "EXCLUDED_PERSONAL_DATA"
EXCLUDED_PRIVACY_UNDETERMINED = "EXCLUDED_PRIVACY_UNDETERMINED"
WITHHELD_VALUE_SCREEN = "WITHHELD_VALUE_SCREEN"
DISTRIBUTION_STATUSES = (
    PROVIDED, NOT_CANDIDATE, NO_VALID_VALUES, EXCLUDED_DISPLAY_TYPE,
    EXCLUDED_PERSONAL_DATA, EXCLUDED_PRIVACY_UNDETERMINED, WITHHELD_VALUE_SCREEN,
)

DISPLAY_FIELDS = (
    "display_type", "display_type_reason", "display_rule_version",
    "value_distribution_status", "value_distribution",
)

TOP_VALUE_LIMIT = 10
# Longer values are treated as free text. It also keeps the JSON below the 8000
# bytes a SQL analytics endpoint string column shows.
MAX_VALUE_LENGTH = 100

# --- Candidate criteria -------------------------------------------------------
# Below this many valid values a column needs a code or category name.
SMALL_VALID_COUNT = 20
SMALL_MAX_DISTINCT = 10
NAMED_MAX_DISTINCT = 50
NAMED_MAX_RATIO = 0.5
UNNAMED_MAX_DISTINCT = 20
UNNAMED_MAX_RATIO = 0.2
ELIGIBLE_TYPES = ("STRING", "INTEGER", "BOOLEAN")

_CODE_NAME_TOKENS = frozenset({
    "code", "codes", "cd", "status", "stat", "type", "typ", "flag", "flg", "yn",
})
_CODE_NAME_SUBSTRINGS = ("코드", "상태", "유형", "구분", "여부")
_CATEGORY_NAME_TOKENS = frozenset({
    "category", "categories", "cat", "grade", "class", "kind", "group", "level",
    "gender", "sex", "channel", "region", "segment", "method", "reason", "priority",
})
_CATEGORY_NAME_SUBSTRINGS = ("분류", "등급", "종류", "채널", "지역", "성별", "방식", "사유")
_IDENTIFIER_NAME_TOKENS = frozenset({
    "id", "ids", "uid", "uuid", "guid", "no", "num", "number", "key", "seq", "identifier",
})
_IDENTIFIER_NAME_SUBSTRINGS = ("번호", "아이디", "식별")
# Quantities and dates. A few bad values make such a column STRING, and it still
# is not a category.
_MEASURE_NAME_TOKENS = frozenset({
    "qty", "quantity", "amount", "amt", "price", "cost", "count", "cnt", "total",
    "sum", "rate", "ratio", "date", "dt", "datetime", "time", "timestamp",
})
_MEASURE_NAME_SUBSTRINGS = (
    "수량", "금액", "가격", "건수", "합계", "비율", "일자", "일시", "날짜",
)

# --- Privacy: column names ----------------------------------------------------
# Never given a distribution: credentials, government IDs, sensitive categories.
_RESTRICTED_TOKENS = frozenset({
    "password", "passwd", "pwd", "secret", "token", "apikey", "ssn", "rrn",
    "resident", "passport", "license", "licence", "religion", "religious", "health",
    "disease", "diagnosis", "disability", "blood", "political", "criminal",
    "biometric", "race", "ethnicity", "salary", "income",
})
_RESTRICTED_SUBSTRINGS = (
    "비밀번호", "주민", "여권", "면허", "종교", "질병", "진단", "장애", "건강", "혈액",
    "병력", "정당", "노조", "범죄", "인종", "급여", "연봉", "소득",
)
# Person, contact, account, location and free-text columns. A name that ends in a
# classification word ("account_status", "카드유형") describes a category instead.
_PERSONAL_TOKENS = frozenset({
    "fullname", "firstname", "lastname", "surname", "username", "nickname",
    "address", "addr", "zip", "zipcode", "postal", "postcode", "card", "account",
    "acct", "iban", "bank", "ip", "ipaddress", "mac", "imei", "lat", "lon", "lng",
    "latitude", "longitude", "gps", "manager", "owner", "assignee", "agent",
    "writer", "author", "contact", "memo", "note", "notes", "comment", "comments",
    "remark", "remarks", "description", "desc", "content", "message", "msg", "text",
})
_PERSONAL_SUBSTRINGS = (
    "이름", "성명", "성함", "주소", "우편", "카드", "계좌", "은행", "위치", "담당",
    "작성자", "상담사", "상담원", "대표자", "예금주", "수령인", "수취인", "보호자",
    "신청인", "신청자", "연락처", "메모", "비고", "내용", "설명", "의견",
)
_CLASSIFICATION_TOKENS = frozenset({
    "type", "status", "flag", "yn", "grade", "category", "class", "kind",
})
_CLASSIFICATION_SUFFIXES = ("유형", "상태", "구분", "여부", "등급", "종류", "분류")
# "name", "nm" and a trailing "명" mean a person's name unless one of these precedes.
_OBJECT_NAME_TOKENS = frozenset({
    "code", "cd", "status", "type", "category", "grade", "class", "product", "prod",
    "item", "brand", "model", "channel",
})
_OBJECT_NAME_PREFIXES = (
    "상품", "제품", "품목", "브랜드", "모델", "코드", "상태", "유형", "구분", "등급",
    "분류", "채널",
)

# --- Privacy: stored values ---------------------------------------------------
_VALUE_SCREENS = (
    re.compile(r"[^@\s]+@[^@\s]+\.[^@\s]+"),                       # e-mail
    re.compile(r"://"),                                            # link
    re.compile(
        r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
    ),                                                             # UUID
    re.compile(r"(?<!\d)0\d{1,2}[ .\-)]{0,2}\d{3,4}[ .\-]?\d{4}(?!\d)"),  # phone
    # Nine or more digits, with or without separators: phone with a country code,
    # resident registration, account and card numbers.
    re.compile(r"(?:\d[ .\-]?){8,}\d"),
)


def _words(column_name: str) -> list[str]:
    spaced = re.sub(r"([a-z0-9])([A-Z])", r"\1 \2", column_name or "")
    words = [word for word in re.split(r"[^a-z0-9]+", spaced.casefold()) if word]
    # Salesforce custom fields end in "__c".
    if (column_name or "").endswith("__c") and len(words) > 1:
        words = words[:-1]
    return words


def _name_has(column_name: str, tokens: frozenset, substrings: tuple) -> bool:
    return bool(set(_words(column_name)) & tokens) or any(
        part in (column_name or "") for part in substrings
    )


def restricted_name(column_name: str) -> bool:
    """True when the name alone says the values must not be stored."""
    from semantic.semantic_detection import column_name_evidence

    if _name_has(column_name, _RESTRICTED_TOKENS, _RESTRICTED_SUBSTRINGS):
        return True
    words = _words(column_name)
    korean = re.sub(r"[^가-힣]", "", column_name or "")
    if (words and words[-1] in _CLASSIFICATION_TOKENS) or korean.endswith(
        _CLASSIFICATION_SUFFIXES
    ):
        return False
    for index, word in enumerate(words):
        if word in ("name", "nm"):
            if index == 0 or words[index - 1] not in _OBJECT_NAME_TOKENS:
                return True
        # Written without a separator: "customername", "CUSTNM", "homeaddr".
        elif word.endswith(("name", "nm")):
            if word.removesuffix("name").removesuffix("nm") not in _OBJECT_NAME_TOKENS:
                return True
        elif word.endswith(("address", "addr")):
            return True
    if korean.endswith("명") and not korean[:-1].endswith(_OBJECT_NAME_PREFIXES):
        return True
    return (
        _name_has(column_name, _PERSONAL_TOKENS, _PERSONAL_SUBSTRINGS)
        or bool(column_name_evidence(column_name)[0])
    )


def screened_value(value: str) -> bool:
    """True when one value looks personal, linked or like free text."""
    return len(value) > MAX_VALUE_LENGTH or any(
        pattern.search(value) for pattern in _VALUE_SCREENS
    )


def _plan(
    status: str | None, reason: str | None, display_type: str | None = None,
    aggregate: bool = False,
) -> dict[str, Any]:
    return {
        "display_type": display_type,
        "display_type_reason": reason,
        "display_rule_version": DISPLAY_RULE_VERSION if status else None,
        "value_distribution_status": status,
        "value_distribution": None,
        "aggregate": aggregate,
    }


def plan_display(profile: dict[str, Any], inference: dict[str, Any]) -> dict[str, Any]:
    """Decide one column's badge and whether its values have to be counted.

    ``profile`` is the column's finished basic profile and ``inference`` its type
    inference row. A row without ``display_type_rule_version`` predates display
    detection, so the column stays unjudged (every field NULL): it might be a link
    or an identifier that nobody has looked for.
    """
    if not inference.get("display_type_rule_version"):
        return _plan(None, None)
    column_name = profile["column_name"]
    valid = profile["total_count"] - profile["null_count"] - profile["empty_count"]
    inferred = inference.get("display_type")
    if inferred in INFERRED_DISPLAY_TYPES:
        status = EXCLUDED_DISPLAY_TYPE if valid else NO_VALID_VALUES
        return _plan(status, inference.get("display_type_reason"), inferred)
    if not valid:
        return _plan(NO_VALID_VALUES, "NO_VALID_VALUE")

    semantic_status = inference.get("semantic_status")
    if inference.get("semantic_type"):
        return _plan(EXCLUDED_PERSONAL_DATA, "SEMANTIC_TYPE")
    if semantic_status not in ("NOT_DETECTED", "NO_DATA"):
        return _plan(EXCLUDED_PRIVACY_UNDETERMINED, "SEMANTIC_UNDETERMINED")
    if restricted_name(column_name):
        return _plan(EXCLUDED_PERSONAL_DATA, "RESTRICTED_NAME")

    data_type = profile["inferred_data_type"]
    code_named = _name_has(column_name, _CODE_NAME_TOKENS, _CODE_NAME_SUBSTRINGS)
    named = code_named or _name_has(
        column_name, _CATEGORY_NAME_TOKENS, _CATEGORY_NAME_SUBSTRINGS
    )
    words = _words(column_name)
    # "price_type" or "date_flag" describe a category despite the first word.
    classifies = bool(words) and words[-1] in _CLASSIFICATION_TOKENS | {"code", "cd"}
    classifies = classifies or column_name.endswith(_CLASSIFICATION_SUFFIXES + ("코드",))
    if data_type not in ELIGIBLE_TYPES:
        return _plan(NOT_CANDIDATE, "NOT_ELIGIBLE_TYPE")
    if not classifies:
        if _name_has(column_name, _IDENTIFIER_NAME_TOKENS, _IDENTIFIER_NAME_SUBSTRINGS):
            return _plan(NOT_CANDIDATE, "IDENTIFIER_NAME")
        if _name_has(column_name, _MEASURE_NAME_TOKENS, _MEASURE_NAME_SUBSTRINGS):
            return _plan(NOT_CANDIDATE, "MEASURE_OR_DATE_NAME")
    # Small integers without such a name are usually quantities.
    if data_type == "INTEGER" and not named:
        return _plan(NOT_CANDIDATE, "INTEGER_WITHOUT_NAME")
    distinct = profile["distinct_count"]
    if distinct >= valid:
        return _plan(NOT_CANDIDATE, "NO_REPETITION")
    boolean = data_type == "BOOLEAN"
    if valid < SMALL_VALID_COUNT:
        if not (named or boolean):
            return _plan(NOT_CANDIDATE, "SMALL_WITHOUT_NAME")
        if distinct > SMALL_MAX_DISTINCT:
            return _plan(NOT_CANDIDATE, "TOO_MANY_VALUES")
    else:
        max_distinct, max_ratio = (
            (NAMED_MAX_DISTINCT, NAMED_MAX_RATIO) if named or boolean
            else (UNNAMED_MAX_DISTINCT, UNNAMED_MAX_RATIO)
        )
        if distinct > max_distinct or distinct / valid > max_ratio:
            return _plan(NOT_CANDIDATE, "TOO_MANY_VALUES")
    if code_named:
        display_type, reason = CODE_CANDIDATE, "CODE_NAME"
    elif inference.get("inference_reason") == "LEADING_ZERO":
        display_type, reason = CODE_CANDIDATE, "LEADING_ZERO"
    else:
        display_type = CATEGORY_CANDIDATE
        reason = "CATEGORY_NAME" if named else "BOOLEAN_VALUES" if boolean else "LOW_CARDINALITY"
    # Personal data such as a person's name cannot be recognised from its shape, so
    # values are read only when the name says the column holds codes or categories.
    # Other candidates keep their badge.
    if not named:
        return _plan(EXCLUDED_PRIVACY_UNDETERMINED, reason, display_type)
    if (profile.get("max_length") or 0) > MAX_VALUE_LENGTH:
        return _plan(WITHHELD_VALUE_SCREEN, reason, display_type)
    return _plan(PROVIDED, reason, display_type, aggregate=True)


def count_values(dataframe: Any, values: list[Any]) -> list[dict[str, Any]]:
    """Exact counts of each expression's non-NULL results, in one query.

    The same ``(column_index, value)`` rows the distinct count uses, grouped by
    value. Only the first ``TOP_VALUE_LIMIT`` values per column, by count and then
    value, reach the driver, with the column's total and distinct counts.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    pairs = F.array(*[
        F.struct(F.lit(index).alias("column_index"), value.alias("value"))
        for index, value in enumerate(values)
    ])
    column = Window.partitionBy("column_index")
    # Binary string order breaks ties, so the list is the same in every run.
    ordered = column.orderBy(F.col("count").desc(), F.col("value").asc())
    rows = (dataframe.select(F.inline(pairs))
            .where(F.col("value").isNotNull())
            .groupBy("column_index", "value").count()
            .select(
                "column_index", "value", "count",
                F.row_number().over(ordered).alias("rank"),
                F.sum("count").over(column).alias("valid_count"),
                F.count(F.lit(1)).over(column).alias("distinct_count"),
            )
            .where(F.col("rank") <= TOP_VALUE_LIMIT)
            .collect())
    results = [{"valid_count": 0, "distinct_count": 0, "top": []} for _ in values]
    for row in sorted(rows, key=lambda item: (item["column_index"], item["rank"])):
        result = results[row["column_index"]]
        result["valid_count"] = int(row["valid_count"])
        result["distinct_count"] = int(row["distinct_count"])
        result["top"].append((row["value"], int(row["count"])))
    return results


def build_display_record(
    profile: dict[str, Any],
    plan: dict[str, Any],
    observed: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """One column's display fields; ``observed`` is its ``count_values`` result."""
    record = {name: profile[name] for name in ("batch_id", "file_id", "column_position")}
    record.update({name: plan.get(name) for name in DISPLAY_FIELDS})
    if not plan["aggregate"]:
        return record
    if observed is None:
        raise RuntimeError("candidate column has no value counts")
    missing = profile["null_count"] + profile["empty_count"]
    valid = profile["total_count"] - missing
    # The counts come from a second read; it has to describe the same rows.
    if (observed["valid_count"], observed["distinct_count"]) != (
        valid, profile["distinct_count"]
    ):
        raise RuntimeError(
            "value counts disagree with the profile at "
            f"column_position={profile['column_position']}"
        )
    top = observed["top"]
    if any(screened_value(value) for value, _ in top):
        record["value_distribution_status"] = WITHHELD_VALUE_SCREEN
        return record
    other = valid - sum(count for _, count in top)
    record["value_distribution"] = json.dumps(
        {
            "top_limit": TOP_VALUE_LIMIT,
            "valid_count": valid,
            "missing_count": missing,
            "distinct_count": observed["distinct_count"],
            "top_values": [
                {"value": value, "count": count, "ratio": _round_half_up(count / valid, 6)}
                for value, count in top
            ],
            "other_count": other,
            "other_distinct_count": observed["distinct_count"] - len(top),
            "other_ratio": _round_half_up(other / valid, 6),
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return record
