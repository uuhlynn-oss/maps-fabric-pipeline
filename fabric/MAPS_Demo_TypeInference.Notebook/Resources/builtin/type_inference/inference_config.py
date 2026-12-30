"""Configuration constants for rule-based type inference."""

INFERENCE_METHOD = "RULE_BASED_SAMPLE"
# Used when the random sample held no usable value for a column and one value
# was selected deterministically from the whole file column instead.
FALLBACK_INFERENCE_METHOD = "RULE_BASED_FALLBACK_SAMPLE"
DEFAULT_SAMPLE_FRACTION = 0.1
DEFAULT_SAMPLE_SEED = 42
DEFAULT_MAX_SAMPLE_ROWS = 10_000

BOOLEAN_TRUE_VALUES = frozenset({"true", "t", "yes", "y"})
BOOLEAN_FALSE_VALUES = frozenset({"false", "f", "no", "n"})

INTEGER_MIN = -(2**63)
INTEGER_MAX = (2**63) - 1
DECIMAL_MAX_PRECISION = 38

TIMESTAMP_PATTERN = (
    r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}"
    r"(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})?$"
)
DATE_PATTERNS = (
    (r"^\d{4}-\d{2}-\d{2}$", "%Y-%m-%d"),
    (r"^\d{4}/\d{2}/\d{2}$", "%Y/%m/%d"),
    (r"^\d{4}\.\d{2}\.\d{2}$", "%Y.%m.%d"),
    (r"^\d{8}$", "%Y%m%d"),
)
INTEGER_PATTERN = r"^[+-]?\d+$"
DECIMAL_PATTERN = r"^[+-]?(?:\d+(?:\.\d+)?|\.\d+)$"
LEADING_ZERO_PATTERN = r"^[+-]?0\d+"
