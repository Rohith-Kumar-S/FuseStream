"""Drives the real Process Data page (Streamlit AppTest) through the Expression rule:
add a process, pick Expression, type the precipitation expression, Check, then a
refused expression, then Save Rule. Rules are saved in a throwaway MongoDB database."""

import os

import pytest

pytest.importorskip("streamlit.testing.v1")
from streamlit.testing.v1 import AppTest  # noqa: E402

APP = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PAGE = os.path.join(APP, "pages", "2_data_processor.py")
TEST_DB = "datafusion_uitest"

needs_mongo = pytest.mark.skipif("MONGO_URI" not in os.environ, reason="needs the Compose MongoDB")


@pytest.fixture
def mongo_db():
    from pymongo import MongoClient

    client = MongoClient(os.environ["MONGO_URI"] + "/?authSource=admin")
    client.drop_database(TEST_DB)
    yield client[TEST_DB]
    client.drop_database(TEST_DB)
    client.close()


@pytest.fixture
def weather(spark):
    schema = (
        "event_time string, textDescription string, temp_c double, presentWeather array<struct<"
        "intensity: string, modifier: string, weather: string, rawString: string, inVicinity: boolean>>"
    )
    rows = [
        ("2027-01-05T12:54:00Z", "Light Rain", 2.0, []),
        ("2027-01-05T13:54:00Z", "Light Snow", 1.7, [("light", "showers", "snow", "-SHSN", False)]),
        ("2027-01-05T14:54:00Z", "Cloudy", 1.1, []),
    ]
    df = spark.createDataFrame(rows, schema)
    df.createOrReplaceTempView("view_weather")
    return df


def page(spark, mongo_db, weather):
    at = AppTest.from_file(PAGE, default_timeout=180)
    state = {
        "spark": spark, "pipeline_db": mongo_db, "input_loaded": "uitest_weather",
        "datasets": {"weather": weather}, "temp_datasets": {"weather": weather}, "dataset_paths": {},
        "views": {"weather": {"view_name": "view_weather"}}, "views_query": "",
        "rules": {}, "temp_rules": {}, "total_rules": 0, "cast": {}, "new_columns": {},
        "fusion_dataset_names": [], "imported_data": [],
    }
    for k, v in state.items():
        at.session_state[k] = v
    return at


def button(at, label):
    return next(b for b in at.button if b.label == label)


@needs_mongo
def test_expression_rule_in_the_process_page(spark, mongo_db, weather):
    with open(os.path.join(APP, "expressions", "precipitation.sql"), encoding="utf-8") as f:
        precipitation = f.read()

    at = page(spark, mongo_db, weather).run()
    assert not at.exception
    at.text_input(key="rule_1").set_value("weather_rules").run()
    button(at, "Add Process").click().run()

    # the new operation is in the list
    op = at.selectbox(key="operation_type_0")
    assert "Expression" in op.options
    op.set_value("Expression").run()
    assert not at.exception

    at.text_input(key="expression_column_name_0").set_value("precipitation").run()
    at.text_area(key="expression_text_0").set_value(precipitation).run()
    at.button(key="expression_check_0").click().run()
    assert not at.exception
    assert [e.value for e in at.error] == []
    assert at.success[0].value.startswith("Allowed. Functions used: coalesce, exists, filter")
    preview = at.dataframe[-1].value
    assert list(preview["precipitation"]) == ["rain", "snow", "none"]

    # a blocked function is refused with the reason
    at.text_area(key="expression_text_0").set_value("reflect('java.lang.System', 'exit', '0')").run()
    at.button(key="expression_check_0").click().run()
    assert any("Refused: function reflect() is always blocked" in e.value for e in at.error)

    # put the real expression back and save the rule
    at.text_area(key="expression_text_0").set_value(precipitation).run()
    button(at, "Save Rule").click().run()
    assert not at.exception
    saved = mongo_db.db_rules.find_one({"input_source": "uitest_weather"})["value"]["weather_rules"]["weather"]
    assert saved == [{
        "process_query": "", "process_type": "SQL", "operation": "Expression",
        "data_map": {"new_column_name": "precipitation", "expression": precipitation},
    }]
