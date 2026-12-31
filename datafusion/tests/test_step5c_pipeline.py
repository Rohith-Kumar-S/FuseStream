"""Part 5c: the time window fusion in the pipeline engine, the JDBC upsert
target, and the live / replay mode. Uses the project's PostgreSQL with throwaway
table names and state sets, removed afterwards."""

import os

import pytest
import pyspark.sql.functions as F

from jdbc_upsert import JdbcUpsert
from pipeline_utils import PipelineUtils
from window_join_stream import META, TABLES, TimeWindowSink, tag_streams
from test_window_join import BIKE_SCHEMA, TRAIN_SCHEMA, WEATHER_SCHEMA, at, bike, full_snapshot, wx


def jdbc():
    return PipelineUtils.project_jdbc()


def query(spark, sql):
    url, user, password = jdbc()
    w = JdbcUpsert(spark, url, user, password, "unused", ["x"])
    conn = w.connect()
    try:
        stmt = conn.createStatement()
        rs = stmt.executeQuery(sql)
        meta = rs.getMetaData()
        out = []
        while rs.next():
            out.append(tuple(rs.getObject(i) for i in range(1, meta.getColumnCount() + 1)))
        stmt.close()
        return out
    finally:
        conn.close()


def drop(spark, tables, state_sets=()):
    url, user, password = jdbc()
    w = JdbcUpsert(spark, url, user, password, "unused", ["x"])
    stmts = [f"DROP TABLE IF EXISTS {t}" for t in tables]
    existing = {r[0] for r in query(spark, "SELECT tablename FROM pg_tables WHERE schemaname='public'")}
    for ss in state_sets:
        stmts += [f"DELETE FROM {t} WHERE state_set = '{ss}'" for t, _ in TABLES.values() if t in existing]
        if META in existing:
            stmts.append(f"DELETE FROM {META} WHERE state_set = '{ss}'")
        stmts += [f"DROP TABLE IF EXISTS {t}_stg_{ss}" for t, _ in TABLES.values()]
    w.execute(stmts)


# ---------- live / replay ----------

def test_replay_mode_names():
    u = PipelineUtils()
    assert PipelineUtils.replay_topic("live.bikes") == "replay.bikes"
    assert PipelineUtils.replay_topic("other.topic") == "other.topic"
    u.pipeline_name, u.mode = "Mobility pipe", "live"
    live = (u.checkpoint_path("ds"), u.target_table("station_conditions"), u.state_set())
    u.mode = "replay"
    replay = (u.checkpoint_path("ds"), u.target_table("station_conditions"), u.state_set())
    assert live == ("checkpoint_dir/Mobility pipe/live/ds", "station_conditions", "mobility_pipe_live")
    assert replay == ("checkpoint_dir/Mobility pipe/replay/ds", "station_conditions_replay", "mobility_pipe_replay")


# ---------- JDBC upsert target ----------

def test_upsert_creates_typed_table_dedupes_and_updates(spark):
    table = "upsert_test_tbl"
    url, user, password = jdbc()
    drop(spark, [table, f"{table}_stg_upsert"])
    try:
        w = JdbcUpsert(spark, url, user, password, table, ["station_id", "event_time"])
        rows = [bike("08:00:00", bikes=1), bike("08:00:00", bikes=1), bike("08:01:00", bikes=2)]   # a duplicate
        w.write(spark.createDataFrame(rows, BIKE_SCHEMA))
        w.write(spark.createDataFrame([bike("08:00:00", bikes=9)], BIKE_SCHEMA))                   # update
        got = query(spark, f"SELECT bikes_available FROM {table} ORDER BY event_time")
        assert [r[0] for r in got] == [9, 2]
        types = dict(query(spark, "SELECT column_name, data_type FROM information_schema.columns "
                                  f"WHERE table_name = '{table}'"))
        assert types["event_time"] == "timestamp with time zone" and types["lat"] == "double precision"
        pk = query(spark, f"SELECT a.attname FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid "
                          f"AND a.attnum = ANY(i.indkey) WHERE i.indrelid = '{table}'::regclass AND i.indisprimary "
                          "ORDER BY a.attname")
        assert [r[0] for r in pk] == ["event_time", "station_id"]
        with pytest.raises(ValueError, match="not in the dataset"):
            JdbcUpsert(spark, url, user, password, table, ["nope"]).write(spark.createDataFrame(rows, BIKE_SCHEMA))
    finally:
        drop(spark, [table, f"{table}_stg_upsert"])


# ---------- time window sink ----------

def static_roles(spark):
    trains = full_snapshot("07:59:30", [("a", {"direction": 0, "arrival": "08:03:00"})]) \
        + full_snapshot("08:00:30", [], prefix="N")
    return {
        "bikes": spark.createDataFrame([bike("08:00:00"), bike("08:00:00")], BIKE_SCHEMA),
        "trains": spark.createDataFrame(trains + trains, TRAIN_SCHEMA),
        "weather": spark.createDataFrame([wx("07:50:00", 1.0, "rain"), wx("07:55:00", None, "none")],
                                         WEATHER_SCHEMA),
    }


def test_time_window_sink_round_trip(spark):
    """Packs the three roles into one frame, unpacks them in the sink, joins and
    upserts. The same messages twice in one batch give one row; the same batch
    again is skipped."""
    out, ss = "wj_sink_test", "test_sink"
    drop(spark, [out, f"{out}_stg_{ss}"], [ss])
    try:
        union, schemas = tag_streams(static_roles(spark))
        url, user, password = jdbc()
        sink = TimeWindowSink(spark, schemas, url, user, password, ss, out)
        sink.prepare(clear=True)
        sink(union, 0)
        sink(union, 0)   # Spark running the batch again after a crash
        got = query(spark, f"SELECT station_id, next_train_min_0, temp_c, precipitation FROM {out}")
        assert got == [("s-kendall", 3.0, 1.0, "none")]   # temp from 07:50, precipitation from 07:55
        types = dict(query(spark, "SELECT column_name, data_type FROM information_schema.columns "
                                  f"WHERE table_name = '{out}'"))
        assert types["event_time"] == "timestamp with time zone"
    finally:
        drop(spark, [out, f"{out}_stg_{ss}"], [ss])


def test_live_start_reads_recent_data_only():
    now = 2_000_000_000
    opts = PipelineUtils.stream_start_options
    assert opts("live", "live.bikes", now) == {"startingTimestamp": str((now - 600) * 1000),
                                               "startingOffsetsByTimestampStrategy": "latest"}
    assert opts("live", "live.mbta", now)["startingTimestamp"] == str((now - 900) * 1000)   # before the bikes
    assert opts("live", "live.weather", now)["startingTimestamp"] == str((now - 7200) * 1000)
    assert opts("replay", "replay.bikes", now) == {"startingOffsets": "earliest"}
    assert opts("live", "sales_topic", now) == {"startingOffsets": "earliest"}   # Step 0 streams unchanged


def test_fresh_live_run_clears_checkpoint(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    u = PipelineUtils()
    u.pipeline_name, u.mode = "p", "live"
    path = u.checkpoint_path("ds")
    os.makedirs(os.path.join(path, "offsets"))
    assert u.fresh_checkpoint("ds") == path and os.path.isdir(path)   # Step 0 style live stream keeps it
    u.fresh_live = True
    assert u.fresh_checkpoint("ds") == path and not os.path.exists(path)


def test_live_restart_clears_state_but_keeps_rows(spark):
    out, ss = "wj_live_keep_test", "test_live_keep"
    drop(spark, [out, f"{out}_stg_{ss}"], [ss])
    try:
        union, schemas = tag_streams(static_roles(spark))
        url, user, password = jdbc()
        sink = TimeWindowSink(spark, schemas, url, user, password, ss, out)
        sink.prepare(clear=True)
        sink(union, 0)
        state = lambda: sum(query(spark, f"SELECT count(*) FROM {t} WHERE state_set = '{ss}'")[0][0]
                            for t, _ in TABLES.values())
        assert state() > 0

        restarted = TimeWindowSink(spark, schemas, url, user, password, ss, out)
        restarted.prepare(clear=True, keep_output=True)        # what a fresh live run does
        assert state() == 0
        assert query(spark, f"SELECT count(*) FROM {META} WHERE state_set = '{ss}'")[0][0] == 0
        assert query(spark, f"SELECT station_id FROM {out}") == [("s-kendall",)]   # rows kept

        restarted.prepare(clear=True)                          # replay: the table is emptied
        assert query(spark, f"SELECT count(*) FROM {out}")[0][0] == 0
    finally:
        drop(spark, [out, f"{out}_stg_{ss}"], [ss])


def test_tag_streams_names_missing_columns(spark):
    roles = static_roles(spark)
    roles["bikes"] = roles["bikes"].drop("nearest_stop")
    with pytest.raises(ValueError, match="bikes dataset has no column.*nearest_stop"):
        tag_streams(roles)


# ---------- the engine: time window fusion and its target ----------

def streaming_roles(spark):
    """Streams with the right columns, from Spark's rate source (no Kafka needed)."""
    rate = spark.readStream.format("rate").option("rowsPerSecond", 1).load()
    ts = F.col("timestamp")
    bikes = rate.select(ts.alias("event_time"), F.lit("s1").alias("station_id"), F.lit("S1").alias("station_name"),
                        F.lit(42.3).alias("lat"), F.lit(-71.1).alias("lon"), F.lit(1).alias("bikes_available"),
                        F.lit(2).alias("docks_available"), F.lit("place-x").alias("nearest_stop"),
                        F.lit(10.0).alias("stop_distance_m"))
    trains = rate.select(ts.alias("event_time"), F.lit("t1").alias("trip_id"), F.lit(1).alias("snapshot_size"))
    weather = rate.select(ts.alias("event_time"), F.lit(1.0).alias("temp_c"), F.lit("none").alias("precipitation"))
    return {"bikes_ds": bikes, "trains_ds": trains, "weather_ds": weather}


ROLES = {"bikes": "bikes_ds", "trains": "trains_ds", "weather": "weather_ds"}


def target(upsert=True, key=("station_id", "event_time"), table="wj_engine_test"):
    return {"type": "jdbc", "jdbc_table_name": table, "upsert": upsert, "key_columns": list(key),
            "datasets": ["conditions"], "part_of_stream": ["conditions"]}


def test_time_window_fusion_needs_streams_and_roles(spark):
    u = PipelineUtils(spark, temp_datasets_state=streaming_roles(spark))
    with pytest.raises(ValueError, match="no dataset chosen"):
        u.time_window_fuse("conditions", {"bikes": "bikes_ds"})
    u.temp_datasets_state["static"] = spark.createDataFrame([bike("08:00:00")], BIKE_SCHEMA)
    with pytest.raises(ValueError, match="not a stream"):
        u.time_window_fuse("conditions", {**ROLES, "bikes": "static"})


def test_time_window_target_must_be_an_upsert_on_the_key(spark):
    u = PipelineUtils(spark, temp_datasets_state=streaming_roles(spark))
    u.time_window_fuse("conditions", ROLES)
    with pytest.raises(ValueError, match="needs a JDBC target with upsert"):
        u.export_datasets(target(upsert=False))
    with pytest.raises(ValueError, match="needs a JDBC target with upsert"):
        u.export_datasets(target(key=("station_id",)))


def test_time_window_target_builds_one_query_per_mode(spark):
    for mode in ("live", "replay"):
        u = PipelineUtils(spark, temp_datasets_state=streaming_roles(spark))
        u.pipeline_name, u.mode = "engine test", mode
        table = u.target_table("wj_engine_test")
        try:
            u.time_window_fuse("conditions", ROLES)
            _, queries = u.export_datasets(target())
            assert len(queries) == 1
            assert {r[0] for r in query(spark, "SELECT tablename FROM pg_tables WHERE schemaname='public'")} >= {table}
        finally:
            drop(spark, [table, f"{table}_stg_{u.state_set()}"], [u.state_set()])
