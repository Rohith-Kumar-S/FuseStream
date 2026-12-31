"""The Expression rule's check: allowed list, always blocked functions, row level only,
deterministic only. Run: docker exec datafusion-app python3 -m pytest tests -q"""

import pytest

from expression_rule import (ALLOWED_FUNCTIONS, ALWAYS_BLOCKED, ExpressionError, apply_expression,
                             check_expression, parse_functions)


@pytest.fixture(scope="module")
def df(spark):
    return spark.createDataFrame(
        [("  Light Rain ", 3, [1, 2], 1799154900), (None, None, [], None)],
        "txt string, n int, arr array<int>, ts long",
    )


# ---------- allowed ----------

@pytest.mark.parametrize(
    "text, used",
    [
        ("n + 1", []),
        ("CASE WHEN n > 2 THEN 'big' ELSE 'small' END", []),
        ("upper(trim(txt))", ["trim", "upper"]),
        ("regexp_extract(txt, '(\\\\w+) (\\\\w+)', 2)", ["regexp_extract"]),
        ("split(trim(txt), ' ')[1]", ["split", "trim"]),
        ("to_timestamp('2027-01-05T13:15:00Z')", ["to_timestamp"]),
        ("timestamp_seconds(coalesce(ts, 0))", ["coalesce", "timestamp_seconds"]),
        ("exists(arr, x -> x > 1)", ["exists"]),
        ("CAST(n AS double) * 2", []),
        ("unix_timestamp(to_timestamp('2027-01-05 13:15:00'))", ["to_timestamp", "unix_timestamp"]),
        ("UPPER(txt)", ["upper"]),  # function names are not case sensitive
    ],
)
def test_allowed_expressions_pass(spark, df, text, used):
    assert check_expression(spark, df, text) == used


def test_apply_sets_the_column(spark, df):
    out = apply_expression(spark, df, "clean", "nullif(lower(trim(txt)), '')")
    assert [r.clean for r in out.collect()] == ["light rain", None]
    replaced = apply_expression(spark, df, "n", "coalesce(n, 0) * 10")  # existing column replaced
    assert [r.n for r in replaced.collect()] == [30, 0]


# ---------- refused ----------

@pytest.mark.parametrize(
    "text, reason",
    [
        ("reflect('java.lang.System', 'exit', '0')", "always blocked"),
        ("java_method('java.lang.Runtime', 'getRuntime')", "always blocked"),
        ("try_reflect('java.lang.System', 'getenv')", "always blocked"),
        ("REFLECT('java.lang.System', 'exit', '0')", "always blocked"),
        ("transform(arr, x -> java_method('java.lang.Math', 'abs', x))", "always blocked"),  # inside a lambda
        ("upper(reflect('a', 'b'))", "always blocked"),  # nested
        ("sum(n)", "not on the allowed list"),            # aggregate
        ("max(n)", "not on the allowed list"),
        ("explode(arr)", "not on the allowed list"),      # generator
        ("rand()", "not on the allowed list"),            # non-deterministic
        ("uuid()", "not on the allowed list"),
        ("current_timestamp()", "not on the allowed list"),
        ("input_file_name()", "not on the allowed list"),
        ("my_udf(n)", "not on the allowed list"),
        ("system.builtin.upper(txt)", "plain function name"),
        ("row_number() OVER (ORDER BY n)", "window"),
        ("(SELECT 1)", "subqueries"),
        ("*", "not allowed"),
        ("", "empty"),
        ("n +", "not a valid"),
    ],
)
def test_refused_before_analysis(spark, df, text, reason):
    with pytest.raises(ExpressionError, match=reason):
        check_expression(spark, df, text)


def test_always_blocked_even_when_added_to_the_list(spark, df):
    allowed = ALLOWED_FUNCTIONS | ALWAYS_BLOCKED
    for name in ALWAYS_BLOCKED:
        with pytest.raises(ExpressionError, match="always blocked"):
            parse_functions(spark, f"{name}('java.lang.System', 'getenv', 'HOME')", allowed)


@pytest.mark.parametrize("text", ["current_timestamp", "current_date", "unix_timestamp()", "now"])
def test_clock_reads_are_refused(spark, df, text):
    # `current_timestamp` without brackets parses as a column name, and Spark reports
    # current_timestamp() and unix_timestamp() as deterministic, so they are caught after analysis
    with pytest.raises(ExpressionError):
        check_expression(spark, df, text)


def test_rand_refused_as_non_deterministic_even_if_listed(spark, df):
    with pytest.raises(ExpressionError, match="not deterministic"):
        check_expression(spark, df, "rand() > 0.5", ALLOWED_FUNCTIONS | {"rand"})


def test_aggregate_refused_after_analysis_even_if_listed(spark, df):
    with pytest.raises(ExpressionError, match="row level"):
        check_expression(spark, df, "max(n)", ALLOWED_FUNCTIONS | {"max"})


def test_unknown_column_is_reported(spark, df):
    with pytest.raises(ExpressionError, match="does not work on this dataset"):
        check_expression(spark, df, "upper(no_such_column)")


def test_empty_column_name_refused(spark, df):
    with pytest.raises(ExpressionError, match="column name"):
        apply_expression(spark, df, " ", "n + 1")


# ---------- the list itself ----------

def test_every_allowed_function_is_a_row_level_builtin(spark):
    registry = spark._jsparkSession.sessionState().functionRegistry()
    ident = spark._jvm.org.apache.spark.sql.catalyst.FunctionIdentifier
    bad = []
    for name in sorted(ALLOWED_FUNCTIONS):
        info = registry.lookupFunction(ident.apply(name))
        if not info.isDefined():
            bad.append(f"{name}: not a Spark function")
        elif info.get().getGroup() in ("agg_funcs", "window_funcs", "generator_funcs"):
            bad.append(f"{name}: {info.get().getGroup()}")
    assert bad == []
    assert not ALLOWED_FUNCTIONS & ALWAYS_BLOCKED
    assert not ALLOWED_FUNCTIONS & {"current_timestamp", "current_date", "now", "rand", "randn", "uuid",
                                    "shuffle", "monotonically_increasing_id", "spark_partition_id"}
