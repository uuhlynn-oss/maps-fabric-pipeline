"""Shared constants for semantic type detection and standard format rules.

Type Inference, Profiling and DQ read the same definitions from here. Patterns are
pattern *bodies* written in the syntax Python ``re`` and Java regex share: Python
uses ``re.fullmatch`` and Spark wraps them in ``^(?:body)\\z``.
"""

EMAIL = "EMAIL"
PHONE = "PHONE"
DATE_OF_BIRTH = "DATE_OF_BIRTH"
SEMANTIC_TYPES = (EMAIL, PHONE, DATE_OF_BIRTH)

STATUS_CONFIRMED = "CONFIRMED"
STATUS_CANDIDATE = "CANDIDATE"
STATUS_AMBIGUOUS = "AMBIGUOUS"
STATUS_NOT_DETECTED = "NOT_DETECTED"
STATUS_NO_DATA = "NO_DATA"
SEMANTIC_STATUSES = (
    STATUS_CONFIRMED, STATUS_CANDIDATE, STATUS_AMBIGUOUS,
    STATUS_NOT_DETECTED, STATUS_NO_DATA,
)

# Version of the detection rules (stored with every Type Inference result).
DETECTION_RULESET_VERSION = "semantic-detect-1.0.0"
# Version of the standard format and cleansing rules used by Profiling and DQ.
# Bump it whenever a pattern or conversion below changes: it is part of dq_run_id.
SEMANTIC_RULE_VERSION = "semantic-format-1.0.0"

# Below this many valid sampled values a column is topped up before deciding.
MIN_VALID_VALUES = 20
SUPPLEMENT_VALUE_LIMIT = 500
NAME_CONFIRM_RATIO = 0.8
VALUE_ONLY_RATIO = 0.9
METADATA_CONFIRM_RATIO = 0.5

# Boundary whitespace, identical to dq.technical_rules (a unit test enforces it).
OUTER_WHITESPACE = "\\u0009-\\u000d\\u0020\\u00a0\\u1680\\u2000-\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000\\ufeff"

# --- Standard formats --------------------------------------------------------
# Account: letters, digits, _ + - and single dots between them. Domain: two or
# more non-empty labels; the last label is two or more letters.
EMAIL_PATTERN = (
    r"[A-Za-z0-9_+\-]+(?:\.[A-Za-z0-9_+\-]+)*"
    r"@(?:[A-Za-z0-9](?:[A-Za-z0-9\-]*[A-Za-z0-9])?\.)+[A-Za-z]{2,}"
)
PHONE_PATTERN = r"[0-9]{3}-[0-9]{4}-[0-9]{4}"
PHONE_DIGIT_COUNT = 11
# Digits with allowed separators (space, tab, dot, hyphen) between digit groups.
PHONE_CONVERTIBLE_PATTERN = r"[0-9]+(?:[ \t.\-]+[0-9]+)*"
PHONE_SEPARATORS = r"[ \t.\-]"
# Year 0000 is excluded so every engine and parser agrees it is not a date.
DATE_PATTERN = r"(?!0000)[0-9]{4}-[0-9]{2}-[0-9]{2}"
# Inputs whose year-month-day order is unambiguous: one repeated separator, or
# exactly eight digits.
DATE_SEPARATED_PATTERN = r"([0-9]{4})([\-/.])([0-9]{1,2})\2([0-9]{1,2})"
DATE_COMPACT_PATTERN = r"([0-9]{4})([0-9]{2})([0-9]{2})"

# Cleansing rule IDs recorded in the DQ results.
CLN_NEWLINES = "CLN_NORMALIZE_NEWLINES"
CLN_TRIM = "CLN_TRIM_BOUNDARY_WHITESPACE"
CLN_PHONE = "CLN_SEMANTIC_PHONE_FORMAT"
CLN_DATE = "CLN_SEMANTIC_DATE_FORMAT"
TYPE_CLEANSING_RULE = {PHONE: CLN_PHONE, DATE_OF_BIRTH: CLN_DATE}

# --- Column name evidence ----------------------------------------------------
# English hints match whole name tokens (never substrings: "hotel" has no "tel").
NAME_TOKENS = {
    EMAIL: frozenset({"email", "emails", "emailaddr", "emailaddress", "mailaddr"}),
    PHONE: frozenset({
        "phone", "phones", "tel", "telno", "mobile", "mobileno", "cellphone",
        "phoneno", "phonenumber", "hp", "hpno",
    }),
    DATE_OF_BIRTH: frozenset({
        "birth", "brth", "dob", "bdate", "birthday", "birthdate", "birthymd",
        "birthdt", "brthdy", "brdt",
    }),
}
# Korean hints match as substrings because names are rarely delimited.
NAME_SUBSTRINGS = {
    EMAIL: ("이메일", "전자우편", "메일주소"),
    PHONE: ("전화", "휴대폰", "핸드폰", "연락처"),
    DATE_OF_BIRTH: ("생년월일", "생일", "출생일"),
}
# A name carrying one of these describes something about the value, not the value.
NEGATIVE_NAME_TOKENS = frozenset({
    "yn", "flag", "agree", "consent", "id", "cd", "code", "type", "domain",
    "cnt", "count", "place", "city", "country", "region", "coupon", "verified",
})
NEGATIVE_NAME_SUBSTRINGS = ("여부", "동의", "코드", "유형", "구분", "장소", "지역", "국가", "쿠폰")
