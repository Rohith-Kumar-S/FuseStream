"""Drives the real Ingest Data page (Streamlit AppTest): one input source with a
database table and two Kafka streams, then Register Input. Saved in a throwaway
MongoDB database; reads the live.weather and live.bikes topics and station_stop_lookup."""

import os

import pytest

from streamlit.testing.v1 import AppTest

APP = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PAGE = os.path.join(APP, "pages", "1_data_injestion.py")
SAMPLES = os.path.join(APP, "data", "schema_samples")
TEST_DB = "datafusion_uitest_ingest"

needs_services = pytest.mark.skipif(
    not {"MONGO_URI", "POSTGRES_DB"} <= set(os.environ), reason="needs the Compose MongoDB, Postgres and Kafka"
)


@pytest.fixture
def mongo_db():
    from pymongo import MongoClient

    client = MongoClient(os.environ["MONGO_URI"] + "/?authSource=admin")
    client.drop_database(TEST_DB)
    yield client[TEST_DB]
    client.drop_database(TEST_DB)
    client.close()


def sample(name):
    with open(os.path.join(SAMPLES, f"{name}.json"), encoding="utf-8") as f:
        return f.read()


def add_stream(at, topic, name):
    at.text_input(key="server_spec").set_value("rk-kafka:29093")
    at.text_input(key="topic_to_subscribe").set_value(topic)
    at.text_area(key="schema_skeleton").set_value(sample(name))
    at.text_input(key="dataframe_name").set_value(name).run()
    next(b for b in at.button if b.label == "Import stream").click().run()
    assert not at.exception


@needs_services
def test_input_source_with_two_streams_and_a_table(spark, mongo_db):
    at = AppTest.from_file(PAGE, default_timeout=300)
    state = {
        "spark": spark, "pipeline_db": mongo_db, "datasets": {}, "temp_datasets": {}, "dataset_paths": {},
        "views": {}, "inputs": {}, "temp_inputs": {}, "total_inputs": 0, "imported_data": [],
        "part_of_stream": [], "input_loaded": "", "temp_rules": {}, "temp_fusions": {}, "temp_targets": {},
    }
    for k, v in state.items():
        at.session_state[k] = v
    at.run()
    assert not at.exception
    at.text_input(key="input_source_name").set_value("uitest_mobility").run()

    # a database table
    assert at.segmented_control(key="data_source_selection").options == ["Link", "Stream", "Table"]
    at.segmented_control(key="data_source_selection").set_value("Table").run()
    at.text_input(key="table_name").set_value("station_stop_lookup")
    at.text_input(key="table_dataframe_name").set_value("station_lookup").run()
    next(b for b in at.button if b.label == "Import table").click().run()
    assert not at.exception and [e.value for e in at.error] == []

    # two streams in the same input source
    at.segmented_control(key="data_source_selection").set_value("Stream").run()
    add_stream(at, "live.weather", "weather")
    add_stream(at, "live.bikes", "bikes")
    listing = at.dataframe[0].value
    assert list(listing["dataframe_name"]) == ["weather", "bikes"]
    assert list(listing["topic_to_subscribe"]) == ["live.weather", "live.bikes"]

    datasets = at.session_state["temp_datasets"]
    assert set(datasets) == {"station_lookup", "weather", "bikes"}
    assert datasets["station_lookup"].count() == 600
    weather_type = dict(datasets["weather"].select("payload.properties.presentWeather").dtypes)
    assert weather_type["presentWeather"].startswith("array<struct<")      # fields kept from the sample
    assert datasets["weather"].count() > 0

    next(b for b in at.button if b.label == "Register Input").click().run()
    assert not at.exception
    saved = mongo_db.input_sources.find_one()["value"]["uitest_mobility"]
    assert [s["topic_to_subscribe"] for s in saved["Streams"]] == ["live.weather", "live.bikes"]
    assert saved["Tables"] == [{"table_name": "station_stop_lookup", "dataframe_name": "station_lookup"}]
    assert "password" not in str(saved).lower()                           # credentials stay in .env
    assert {"weather", "bikes"} <= set(at.session_state["part_of_stream"])
