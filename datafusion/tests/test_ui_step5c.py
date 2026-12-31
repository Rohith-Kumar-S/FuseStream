"""Part 5c pages (Streamlit AppTest): the time window option on Fuse Data and
the upsert option on Data Target. Saved in a throwaway MongoDB database."""

import os

import pytest

pytest.importorskip("streamlit.testing.v1")
from streamlit.testing.v1 import AppTest  # noqa: E402

from test_window_join import BIKE_SCHEMA, TRAIN_SCHEMA, WEATHER_SCHEMA, bike, train, wx  # noqa: E402

APP = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEST_DB = "datafusion_uitest_5c"
needs_mongo = pytest.mark.skipif("MONGO_URI" not in os.environ, reason="needs the Compose MongoDB")


@pytest.fixture
def mongo_db():
    from pymongo import MongoClient

    client = MongoClient(os.environ["MONGO_URI"] + "/?authSource=admin")
    client.drop_database(TEST_DB)
    yield client[TEST_DB]
    client.drop_database(TEST_DB)
    client.close()


def datasets(spark):
    return {
        "bikes_lookup": spark.createDataFrame([bike("08:00:00")], BIKE_SCHEMA),
        "trains_platforms": spark.createDataFrame([train("08:00:00", "t", 1)], TRAIN_SCHEMA),
        "weather": spark.createDataFrame([wx("08:00:00", 1.0, "none")], WEATHER_SCHEMA).drop("temp_c"),
    }


def page(name, spark, mongo_db):
    at = AppTest.from_file(os.path.join(APP, "pages", name), default_timeout=180)
    ds = datasets(spark)
    state = {
        "spark": spark, "pipeline_db": mongo_db, "input_loaded": "uitest_5c",
        "datasets": dict(ds), "temp_datasets": dict(ds), "dataset_paths": {}, "views": {},
        "fusions": {}, "temp_fusions": {}, "total_fusions": 0, "fusion_dataset_names": [],
        "targets": {}, "temp_targets": {}, "total_targets": 0,
        "part_of_stream": ["bikes_lookup", "trains_platforms", "weather"], "imported_data": [],
    }
    for k, v in state.items():
        at.session_state[k] = v
    return at


def button(at, label):
    return next(b for b in at.button if b.label == label)


@needs_mongo
def test_time_window_fusion_on_the_fuse_page(spark, mongo_db):
    at = page("3_data_unifier.py", spark, mongo_db).run()
    assert not at.exception
    at.text_input(key="fusion_1").set_value("tw_fusion").run()
    button(at, "Add Process").click().run()
    at.multiselect(key="datasets_to_fuse_0").set_value(["bikes_lookup", "trains_platforms", "weather"]).run()
    at.text_input(key="fused_dataset_name_0").set_value("conditions").run()
    fuse_by = at.selectbox(key="fuse_by_0")
    assert "time window" in fuse_by.options
    fuse_by.set_value("time window").run()
    assert not at.exception

    # saving without the roles is refused
    button(at, "Save fusion").click().run()
    assert any("choose a dataset" in t.value for t in at.toast)
    assert not list(mongo_db.db_fusions.find({"value.tw_fusion": {"$exists": True}}))

    at.selectbox(key="tw_bikes_0").set_value("bikes_lookup").run()
    at.selectbox(key="tw_trains_0").set_value("trains_platforms").run()
    at.selectbox(key="tw_weather_0").set_value("weather").run()
    text = "\n".join(m.value for m in at.markdown)
    assert "✅ **bikes** (bikes_lookup)" in text and "✅ **trains** (trains_platforms)" in text
    assert "⚠️ **weather** (weather) has no column(s): temp_c" in text   # the column check works

    button(at, "Save fusion").click().run()
    assert not at.exception
    saved = mongo_db.db_fusions.find_one({"input_source": "uitest_5c"})["value"]["tw_fusion"][0]
    assert saved["fuse_by"] == "time window"
    assert saved["time_window"] == {"bikes": "bikes_lookup", "trains": "trains_platforms", "weather": "weather"}
    assert "conditions" in at.session_state["part_of_stream"]


@needs_mongo
def test_upsert_option_on_the_target_page(spark, mongo_db):
    at = page("4_data_sinker.py", spark, mongo_db).run()
    assert not at.exception
    at.selectbox(key="target_type").set_value("jdbc").run()
    at.text_input(key="jdbc_url").set_value("jdbc:postgresql://rk-postgres:5432/datafusion").run()
    at.text_input(key="jdbc_table_name").set_value("station_conditions").run()
    at.text_input(key="jdbc_username").set_value("u").run()
    at.text_input(key="jdbc_password").set_value("p").run()
    assert at.text_input(key="jdbc_key_columns").disabled
    at.checkbox(key="jdbc_upsert").check().run()
    assert at.text_input(key="jdbc_key_columns").value == "station_id, event_time"
    at.text_input(key="target_name").set_value("conditions_target").run()
    at.multiselect(key="target_datasets").set_value(["bikes_lookup"]).run()
    button(at, "Save target").click().run()
    assert not at.exception
    saved = mongo_db.db_targets.find_one({"input_source": "uitest_5c"})["value"]["conditions_target"]
    assert saved["upsert"] is True and saved["key_columns"] == ["station_id", "event_time"]
    assert saved["jdbc_table_name"] == "station_conditions"


@needs_mongo
def test_time_window_as_the_second_process_uses_the_first_output(spark, mongo_db):
    """Two processes: the second one's widgets must use their own index (the old
    callbacks captured the loop variable late) and can pick the first one's output."""
    at = page("3_data_unifier.py", spark, mongo_db).run()
    at.text_input(key="fusion_1").set_value("two_step").run()
    button(at, "Add Process").click().run()
    button(at, "Add Process").click().run()     # both rows exist before process 0 is edited
    at.multiselect(key="datasets_to_fuse_0").set_value(["bikes_lookup", "trains_platforms"]).run()
    at.text_input(key="fused_dataset_name_0").set_value("bikes_union").run()
    at.selectbox(key="fuse_by_0").set_value("row").run()
    assert not at.exception
    assert "bikes_union" in at.multiselect(key="datasets_to_fuse_1").options
    at.multiselect(key="datasets_to_fuse_1").set_value(["bikes_union", "trains_platforms", "weather"]).run()
    at.text_input(key="fused_dataset_name_1").set_value("conditions").run()
    at.selectbox(key="fuse_by_1").set_value("time window").run()
    assert at.selectbox(key="fuse_by_0").value == "row"      # process 0 not overwritten
    at.selectbox(key="tw_bikes_1").set_value("bikes_union").run()
    at.selectbox(key="tw_trains_1").set_value("trains_platforms").run()
    at.selectbox(key="tw_weather_1").set_value("weather").run()
    button(at, "Save fusion").click().run()
    assert not at.exception
    saved = mongo_db.db_fusions.find_one({"input_source": "uitest_5c"})["value"]["two_step"]
    assert [p["fuse_by"] for p in saved] == ["row", "time window"]
    assert saved[1]["time_window"]["bikes"] == "bikes_union"
