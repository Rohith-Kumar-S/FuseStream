"""The "Expression" rule: set a column from one Spark SQL expression.

Only row level, deterministic expressions are accepted, so a replay gives the
same result every time:

1. Spark's own parser builds the expression tree. Every function in it must be
   on ALLOWED_FUNCTIONS. ALWAYS_BLOCKED functions are refused even if someone
   adds them to the list. Subqueries, window expressions, `*`, and functions
   named with a catalog or schema are refused.
2. The expression is then analyzed against the dataset. It must stay one row in,
   one row out (a plain projection), be deterministic, and not read the clock
   (current_timestamp, now, unix_timestamp() and friends, which Spark itself
   reports as deterministic).
"""

import pyspark.sql.functions as F

ALWAYS_BLOCKED = frozenset({"reflect", "java_method", "try_reflect"})

# Deterministic, row level built-in functions. tests/test_expression_rule.py checks
# that each one exists in this Spark version and is not an aggregate, window,
# generator or non-deterministic function.
ALLOWED_FUNCTIONS = frozenset(
    {
        # conditional and null handling (CASE WHEN, IN, LIKE, RLIKE, CAST,
        # comparison and arithmetic are syntax, not functions)
        "coalesce", "if", "ifnull", "nullif", "nvl", "nvl2", "nanvl",
        "isnull", "isnotnull", "isnan", "greatest", "least",
        # strings
        "lower", "upper", "lcase", "ucase", "initcap", "trim", "ltrim", "rtrim", "btrim",
        "length", "char_length", "character_length", "concat", "concat_ws",
        "substring", "substr", "left", "right", "lpad", "rpad", "replace", "translate",
        "regexp_extract", "regexp_extract_all", "regexp_replace", "regexp_like", "rlike",
        "split", "split_part", "instr", "locate", "position", "startswith", "endswith",
        "contains", "repeat", "reverse", "format_string", "ascii", "chr",
        # numbers
        "abs", "round", "bround", "floor", "ceil", "ceiling", "sign", "signum", "sqrt",
        "pow", "power", "exp", "ln", "log", "log10", "mod", "pmod", "negative", "positive",
        "try_add", "try_subtract", "try_multiply", "try_divide",
        # type conversion shortcuts
        "int", "bigint", "double", "float", "string", "boolean", "date", "timestamp",
        # dates and times (current_* are not here: they read the clock)
        "to_timestamp", "try_to_timestamp", "to_date", "timestamp_seconds", "timestamp_millis",
        "unix_seconds", "unix_millis", "unix_timestamp", "to_unix_timestamp", "from_unixtime",
        "date_format", "to_utc_timestamp", "from_utc_timestamp", "date_add", "date_sub",
        "datediff", "add_months", "year", "month", "day", "dayofmonth", "dayofweek",
        "hour", "minute", "second", "date_trunc", "trunc", "make_date", "make_timestamp",
        "extract", "date_part",
        # arrays, maps, structs and JSON
        "size", "cardinality", "element_at", "try_element_at", "array_contains",
        "exists", "forall", "filter", "transform", "array_join", "array_distinct",
        "array_min", "array_max", "array_position", "sort_array", "slice", "array",
        "struct", "named_struct", "map_keys", "map_values", "flatten", "arrays_overlap",
        "array_union", "array_intersect", "array_except", "get_json_object",
        "json_array_length", "to_json",
    }
)

# Parsed node types that are never row level
BLOCKED_NODES = {
    "ScalarSubquery": "subqueries are not allowed",
    "Exists": "subqueries are not allowed",
    "ListQuery": "subqueries are not allowed",
    "InSubquery": "subqueries are not allowed",
    "LateralSubquery": "subqueries are not allowed",
    "WindowExpression": "window expressions are not allowed",
    "UnresolvedWindowExpression": "window expressions are not allowed",
    "UnresolvedStar": "* is not allowed",
    "UnresolvedRegex": "column regexes are not allowed",
}

# Analyzed expressions that read the clock or the session
CLOCK_NODES = ("Current", "Now", "LocalTimestamp")


class ExpressionError(ValueError):
    """The expression is not allowed or does not work on the dataset."""


def _children(node):
    seq = node.children()
    return [seq.apply(i) for i in range(seq.size())]


def _walk(node):
    yield node
    for child in _children(node):
        yield from _walk(child)


def _name_parts(node):
    parts = node.nameParts()
    return [parts.apply(i) for i in range(parts.size())]


def parse_functions(spark, text, allowed=ALLOWED_FUNCTIONS):
    """Check the parsed expression and return the functions it uses (lower case)."""
    if not text or not text.strip():
        raise ExpressionError("the expression is empty")
    try:
        tree = spark._jsparkSession.sessionState().sqlParser().parseExpression(text)
    except Exception as e:  # noqa: BLE001  (py4j wraps ParseException)
        raise ExpressionError(f"not a valid Spark SQL expression: {_first_line(e)}") from None
    used = []
    for node in _walk(tree):
        kind = node.getClass().getSimpleName()
        if kind in BLOCKED_NODES:
            raise ExpressionError(BLOCKED_NODES[kind])
        if kind == "UnresolvedFunction":
            parts = _name_parts(node)
            name = parts[-1].lower()
            if len(parts) > 1:
                raise ExpressionError(f"use the plain function name, not {'.'.join(parts)}")
            if name in ALWAYS_BLOCKED:
                raise ExpressionError(f"function {name}() is always blocked")
            if name not in allowed:
                raise ExpressionError(f"function {name}() is not on the allowed list")
            if node.isDistinct() or node.filter().isDefined():
                raise ExpressionError(f"{name}() with DISTINCT or FILTER is an aggregate")
            used.append(name)
    return sorted(set(used))


def check_expression(spark, df, text, allowed=ALLOWED_FUNCTIONS):
    """Full check against a dataset. Returns the functions used."""
    used = parse_functions(spark, text, allowed)
    try:
        plan = df.select(F.expr(text).alias("_expr"))._jdf.queryExecution().analyzed()
    except Exception as e:  # noqa: BLE001  (AnalysisException: unknown column, wrong types)
        raise ExpressionError(f"does not work on this dataset: {_first_line(e)}") from None
    if plan.getClass().getSimpleName() != "Project":
        raise ExpressionError("only row level expressions are allowed")
    expr = plan.projectList().apply(0)
    if not expr.deterministic():
        raise ExpressionError("the expression is not deterministic")
    for node in _walk(expr):
        if node.getClass().getSimpleName().startswith(CLOCK_NODES):
            raise ExpressionError("the expression reads the current time, so a replay would differ")
    return used


def apply_expression(spark, df, column, text, allowed=ALLOWED_FUNCTIONS):
    """Check the expression, then set `column` from it."""
    if not column or not column.strip():
        raise ExpressionError("the new column name is empty")
    check_expression(spark, df, text, allowed)
    return df.withColumn(column.strip(), F.expr(text))


def _first_line(e):
    msg = str(e).strip()
    for line in msg.splitlines():
        line = line.strip()
        if line and not line.startswith(("An error occurred", "py4j", "Traceback")):
            return line[:300]
    return msg[:300]
