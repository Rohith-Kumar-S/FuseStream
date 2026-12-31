"""Step 5a engine additions: Explode keep-empty option, Expression rule in the rule
runner, database table source, several streams per input source."""

import os

import pytest

from pipeline_engine import Pipeline
from pipeline_utils import PipelineUtils


def utils_with(spark, name, df):
    u = PipelineUtils(spark)
    u.datasets_state[name] = df
    u.temp_datasets_state[name] = df
    u.views_state[name] = {"view_name": f"view_{name}"}
    return u


# ---------- Explode ----------

@pytest.fixture(scope="module")
def trips(spark):
    return spark.createDataFrame(
        [("T1", [{"stop_id": "70061"}, {"stop_id": "70063"}]), ("T2-canceled", []), ("T3", None)],
        "trip_id string, stops array<struct<stop_id: string>>",
    )


def explode_rule(keep_empty):
    data_map = {"new_column_name": "stu", "data_reference": "stops"}
    if keep_empty is not None:
        data_map["keep_empty"] = keep_empty
    return {"trips": [{"operation": "Explode", "data_map": data_map}]}


def test_explode_drops_empty_lists_by_default(spark, trips):
    u = utils_with(spark, "trips", trips)
    assert u.test_rule(explode_rule(None), from_ui=False)
    rows = u.temp_datasets_state["trips"].select("trip_id").collect()
    assert sorted(r.trip_id for r in rows) == ["T1", "T1"]


def test_explode_keep_empty_keeps_one_row_per_empty_or_null_list(spark, trips):
    u = utils_with(spark, "trips", trips)
    assert u.test_rule(explode_rule(True), from_ui=False)
    out = u.temp_datasets_state["trips"]
    rows = sorted((r.trip_id, r.stu.stop_id if r.stu else None) for r in out.collect())
    assert rows == [("T1", "70061"), ("T1", "70063"), ("T2-canceled", None), ("T3", None)]
    # distinct trips are all still there, so snapshot counts keep working
    assert out.select("trip_id").distinct().count() == 3


# ---------- Expression in the rule runner ----------

def test_expression_rule_runs_in_test_rule(spark, trips):
    u = utils_with(spark, "trips", trips)
    rule = {"trips": [
        {"operation": "Explode", "data_map": {"new_column_name": "stu", "data_reference": "stops", "keep_empty": True}},
        {"operation": "Expression", "data_map": {"new_column_name": "has_stop", "expression": "stu.stop_id IS NOT NULL"}},
    ]}
    assert u.test_rule(rule, from_ui=False)
    got = sorted((r.trip_id, r.has_stop) for r in u.temp_datasets_state["trips"].collect())
    assert got == [("T1", True), ("T1", True), ("T2-canceled", False), ("T3", False)]


def test_refused_expression_fails_the_rule(spark, trips):
    u = utils_with(spark, "trips", trips)
    rule = {"trips": [{"operation": "Expression",
                       "data_map": {"new_column_name": "x", "expression": "reflect('java.lang.System', 'exit', '0')"}}]}
    assert u.test_rule(rule, from_ui=False) is False


def test_processor_failure_stops_the_pipeline(spark, monkeypatch):
    p = Pipeline(spark=spark)
    monkeypatch.setattr(p.pipeline_utils, "import_data", lambda *a, **k: (True, []))
    monkeypatch.setattr(p.pipeline_utils, "test_rule", lambda rule, from_ui=True: False)
    pipeline = [
        {"layer_type": "Source", "layer_selection": {"Link": {}, "Streams": [], "Tables": []}},
        {"layer_type": "Processor", "layer_selection": {}},
    ]
    with pytest.raises(ValueError, match="Processor layer failed"):
        p.execute(pipeline, 0, {0: {}})


# ---------- several streams and tables per input source ----------

STREAM_A = {"dataframe_name": "bikes", "topic_to_subscribe": "live.bikes", "server_spec": "rk-kafka:29093"}
STREAM_B = {"dataframe_name": "weather", "topic_to_subscribe": "live.weather", "server_spec": "rk-kafka:29093"}


@pytest.mark.parametrize(
    "source, expected",
    [
        ({"Streams": [STREAM_A, STREAM_B]}, [STREAM_A, STREAM_B]),
        ({"Stream": STREAM_A}, [STREAM_A]),                       # older inputs saved one stream
        ({"Stream": {}}, []),
        ({"Stream": {"stream_from": "kafka", "server_spec": "", "topic_to_subscribe": ""}}, []),
        ({"Streams": [STREAM_B], "Stream": STREAM_A}, [STREAM_B]),  # the list wins
        ({}, []),
        (None, []),
    ],
)
def test_stream_specs(source, expected):
    assert PipelineUtils.stream_specs(source) == expected


def test_source_layer_imports_every_stream_and_table(spark, monkeypatch):
    p = Pipeline(spark=spark)
    calls = []
    monkeypatch.setattr(p.pipeline_utils, "import_data",
                        lambda value, kind, from_ui=True: calls.append((kind, value)) or (True, []))
    tables = [{"table_name": "station_stop_lookup", "dataframe_name": "station_lookup"},
              {"table_name": "stop_platforms", "dataframe_name": "platforms"}]
    source = {"Link": {"source_links": ""}, "Streams": [STREAM_A, STREAM_B], "Tables": tables}
    p.execute([{"layer_type": "Source", "layer_selection": source}], 0, {0: {}})
    assert calls == [("Stream", STREAM_A), ("Stream", STREAM_B), ("Table", tables[0]), ("Table", tables[1])]


# ---------- database table source ----------

needs_postgres = pytest.mark.skipif("POSTGRES_DB" not in os.environ, reason="needs the Compose Postgres")


@needs_postgres
def test_table_source_reads_a_postgres_table(spark):
    url, user, password = PipelineUtils.project_jdbc()
    props = spark._jvm.java.util.Properties()
    props.setProperty("user", user)
    props.setProperty("password", password)
    conn = spark._jvm.org.postgresql.Driver().connect(url, props)
    stmt = conn.createStatement()
    try:
        stmt.execute("DROP TABLE IF EXISTS test_table_source")
        stmt.execute("CREATE TABLE test_table_source (platform_stop_id text PRIMARY KEY, parent_stop_id text)")
        stmt.execute("INSERT INTO test_table_source VALUES ('70061', 'place-alfcl'), ('Alewife-01', 'place-alfcl')")
        u = PipelineUtils(spark)
        ok, names = u.import_data({"table_name": "test_table_source", "dataframe_name": "platforms"}, "Table",
                                  from_ui=False)
        assert ok and names == ["platforms"]
        df = u.temp_datasets_state["platforms"]
        assert sorted(r.platform_stop_id for r in df.collect()) == ["70061", "Alewife-01"]
        assert u.views_state["platforms"]["view_name"] == "view_platforms"
    finally:
        stmt.execute("DROP TABLE IF EXISTS test_table_source")
        conn.close()


@needs_postgres
def test_missing_table_raises_in_a_pipeline(spark):
    u = PipelineUtils(spark)
    with pytest.raises(Exception):
        u.import_data({"table_name": "no_such_table_here", "dataframe_name": "x"}, "Table", from_ui=False)
    with pytest.raises(Exception):
        u.import_data({"table_name": " ", "dataframe_name": "x"}, "Table", from_ui=False)


# ---------- apply_processes (used by Check expression) ----------

from pipeline_utils import RuleStepError  # noqa: E402

NESTED = "payload struct<properties: struct<textDescription: string, temp: struct<value: double>>>"


@pytest.fixture(scope="module")
def nested(spark):
    return spark.createDataFrame([((("Light Rain", (2.0,)),),), ((("Cloudy", (1.0,)),),)], NESTED)


def flatten(new, src):
    return {"operation": "Flatten", "data_map": {"new_column_name": new, "data_reference": src}}


def test_apply_processes_chains_steps_on_a_copy(spark, nested):
    u = utils_with(spark, "weather", nested)
    steps = [flatten("textDescription", "payload.properties.textDescription"),
             flatten("temp_c", "payload.properties.temp.value"),
             {"operation": "Expression", "data_map": {"new_column_name": "warm", "expression": "temp_c > 1.5"}}]
    out = u.apply_processes("weather", steps)
    assert [(r.textDescription, r.temp_c, r.warm) for r in out.collect()] == [("Light Rain", 2.0, True), ("Cloudy", 1.0, False)]
    assert u.temp_datasets_state["weather"].columns == ["payload"]   # nothing applied to the page's state
    assert u.datasets_state["weather"].columns == ["payload"]


@pytest.mark.parametrize(
    "steps, number, operation, reason",
    [
        ([flatten("t", "payload.properties.nope")], 1, "Flatten", "nope"),
        ([flatten("t", "payload.properties.textDescription"), {"operation": "Flatten", "data_map": {}}],
         2, "Flatten", "its settings are empty"),
        ([{"operation": "Expression", "data_map": {"new_column_name": "x", "expression": "rand()"}}],
         1, "Expression", "not on the allowed list"),
        ([{"operation": "Cast", "data_map": {"column_to_cast": "nope", "cast_type": "double"}}], 1, "Cast", "nope"),
        ([flatten("t", "payload.properties.textDescription"),
          {"operation": "Filter", "data_map": {"source_reference": "nope", "operator": "==", "data_reference": "x"}}],
         2, "Filter", "nope"),
    ],
)
def test_apply_processes_names_the_failing_step(spark, nested, steps, number, operation, reason):
    u = utils_with(spark, "weather", nested)
    with pytest.raises(RuleStepError) as e:
        u.apply_processes("weather", steps)
    assert (e.value.number, e.value.operation) == (number, operation)
    assert reason in e.value.reason
