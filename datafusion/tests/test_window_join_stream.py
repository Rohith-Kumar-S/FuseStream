"""Part 5c: the window join's PostgreSQL state store and runner.

Uses state set "test" and output table wj_test_output in the project database,
and removes them afterwards.
"""

import pytest
from pyspark.sql import types as T

from pipeline_utils import PipelineUtils
from window_join import HASH, WindowJoinConfig
from window_join_stream import META, TABLES, PostgresJoinStore, WindowJoinRunner
from test_window_join import BIKE_SCHEMA, at, bike, full_snapshot, mk, wx

OUTPUT = "wj_test_output"
CFG = WindowJoinConfig()
PENDING = T.StructType(list(BIKE_SCHEMA.fields) + [T.StructField(HASH, T.StringType())])
WEATHER = T.StructType([T.StructField("w_time", T.TimestampType()), T.StructField("temp_c", T.DoubleType()),
                        T.StructField("precipitation", T.StringType())])


@pytest.fixture
def store(spark):
    url, user, password = PipelineUtils.project_jdbc()
    s = PostgresJoinStore(spark, url, user, password, "test", OUTPUT, CFG)
    s.ensure_tables(PENDING, WEATHER, runner_for(spark, s).output_schema(PENDING, WEATHER))
    s.clear()
    yield s
    conn = s.connect()
    try:
        s.execute(conn, [f"DELETE FROM {t} WHERE state_set = 'test'" for t, _ in TABLES.values()]
                  + [f"DELETE FROM {META} WHERE state_set = 'test'", f"DROP TABLE IF EXISTS {OUTPUT}"]
                  + [f"DROP TABLE IF EXISTS {s.staging(t)}" for t, _ in TABLES.values()]
                  + [f"DROP TABLE IF EXISTS {s.staging(OUTPUT)}"])
    finally:
        conn.close()


def runner_for(spark, store):
    return WindowJoinRunner(spark, store, CFG)


def output(store):
    conn = store.connect()
    try:
        return store.query(conn, f"SELECT station_id, event_time, next_train_min_0, temp_c FROM {OUTPUT} "
                                 "ORDER BY station_id, event_time")
    finally:
        conn.close()


def count(store, table):
    conn = store.connect()
    try:
        return store.query(conn, f"SELECT count(*) AS n FROM {table} WHERE state_set = 'test'")[0]["n"]
    finally:
        conn.close()


def test_same_message_twice_in_one_batch(spark, store):
    """Item 21: duplicate keys in one batch must not break the upserts."""
    r = runner_for(spark, store)
    r.start(PENDING, WEATHER)
    snap = full_snapshot("07:59:30", [("a", {"direction": 0, "arrival": "08:03:00"})])
    newer = full_snapshot("08:00:30", [], prefix="N")
    w = wx("07:50:00", 1.0, "rain")
    r.process(mk(spark, [bike("08:00:00")] * 2, snap + snap + newer, [w, w]), 0)
    rows = output(store)
    assert len(rows) == 1 and rows[0]["next_train_min_0"] == 3.0 and rows[0]["temp_c"] == 1.0
    assert count(store, "wj_train_trips") == len({(x["event_time"], x["trip_id"]) for x in snap + newer})
    assert count(store, "wj_weather") == 1


def test_restart_continues_from_postgres_and_repeated_batch_is_skipped(spark, store):
    snap = full_snapshot("07:59:30", [("a", {"direction": 0, "arrival": "08:03:00"})])
    r1 = runner_for(spark, store)
    r1.start(PENDING, WEATHER)
    r1.process(mk(spark, [bike("08:00:00")], snap), 0)          # waits for a newer MBTA snapshot
    assert output(store) == [] and count(store, "wj_pending_bikes") == 1

    # "restart": a new runner loads the state from PostgreSQL
    r2 = runner_for(spark, store)
    r2.start(PENDING, WEATHER)
    assert r2.last_batch == 0 and r2.state.meta == r1.state.meta
    assert r2.process(mk(spark, [bike("08:00:00")], snap), 0) is None     # batch 0 again: skipped
    r2.process(mk(spark, trains=full_snapshot("08:00:30", [], prefix="N")), 1)
    rows = output(store)
    assert [(x["station_id"], x["next_train_min_0"]) for x in rows] == [("s-kendall", 3.0)]


def test_late_weather_revision_upserts_the_row(spark, store):
    r = runner_for(spark, store)
    r.start(PENDING, WEATHER)
    trains = full_snapshot("07:59:30", []) + full_snapshot("08:00:30", [], prefix="N")
    r.process(mk(spark, [bike("08:00:00")], trains, [wx("07:00:00", 1.0, "none")]), 0)
    r.process(mk(spark, weather=[wx("07:54:00", 2.0, "rain")]), 1)
    rows = output(store)
    assert len(rows) == 1 and rows[0]["temp_c"] == 2.0


def test_settled_rows_and_old_state_are_pruned(spark, store):
    r = runner_for(spark, store)
    r.start(PENDING, WEATHER)
    trains = full_snapshot("07:59:30", []) + full_snapshot("08:01:30", [], prefix="N")
    r.process(mk(spark, [bike("08:00:00"), bike("08:01:00", "s-2")], trains,
                 [wx("07:50:00", 1.0, "none"), wx("08:01:00", 1.0, "none")]), 0)
    # 08:00 settled and gone from the pending table; 08:01 still pending
    conn = store.connect()
    try:
        left = store.query(conn, "SELECT station_id FROM wj_pending_bikes WHERE state_set = 'test'")
    finally:
        conn.close()
    assert [x["station_id"] for x in left] == ["s-2"]
    assert len(output(store)) == 2
