"""Step 5c measurement: Kafka -> window join -> PostgreSQL, no UI.

Reads replay.bikes, replay.mbta and replay.weather, prepares the three datasets
in code the way the UI rules will (flatten, explode with empty lists kept, the
precipitation expression, the two lookup joins), and runs the window join in
foreachBatch with its state in PostgreSQL. Prints the time per batch.

Usage (in the app container), then start a replay within --wait seconds:
    python3 scripts/bench_window_join.py --wait 300
"""

import argparse
import json
import os
import shutil
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pyspark.sql.functions as F  # noqa: E402
from pymongo import MongoClient  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from pipeline_utils import PipelineUtils  # noqa: E402
from window_join import HASH, Batch, WindowJoinConfig  # noqa: E402
from window_join_stream import PostgresJoinStore, WindowJoinRunner  # noqa: E402

APP = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SAMPLES = os.path.join(APP, "data", "schema_samples")
TOPICS = {"bikes": "replay.bikes", "mbta": "replay.mbta", "weather": "replay.weather"}


def now():
    return datetime.now(timezone.utc)


def session():
    return (SparkSession.builder.appName("WindowJoinBench")
            .config("spark.jars", os.path.join(APP, "dependencies", "jars", "postgresql-42.7.7.jar"))
            .config("spark.sql.ansi.enabled", False)
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", 4)
            .config("spark.default.parallelism", 4)
            .config("spark.ui.showConsoleProgress", False)
            .getOrCreate())


class Prep:
    """Stand-in for the rules the UI will build."""

    def __init__(self, spark, url, user, password):
        self.spark = spark
        self.schemas = {s: spark.read.json(os.path.join(SAMPLES, f"{s}.json")).schema for s in TOPICS}
        read = lambda q: (spark.read.format("jdbc").option("url", url).option("user", user)
                          .option("password", password).option("driver", "org.postgresql.Driver")
                          .option("query", q).load())
        self.lookup = read("SELECT station_id, station_name, lat, lon, nearest_stop, stop_distance_m "
                           "FROM station_stop_lookup").localCheckpoint(eager=True)
        self.platforms = read("SELECT platform_stop_id, parent_stop_id FROM stop_platforms").localCheckpoint(eager=True)
        with open(os.path.join(APP, "expressions", "precipitation.sql")) as f:
            self.precipitation = f.read()

    def parse(self, df, source):
        return (df.filter(F.col("topic") == TOPICS[source])
                .select(F.from_json(F.col("value").cast("string"), self.schemas[source]).alias("m")).select("m.*"))

    def bikes(self, df):
        m = self.parse(df, "bikes")
        b = (m.filter((F.col("payload.is_installed") == 1) & (F.col("payload.is_renting") == 1))
             .select(F.col("event_time").cast("timestamp").alias("event_time"),
                     F.col("payload.station_id").alias("station_id"),
                     F.col("payload.num_bikes_available").cast("int").alias("bikes_available"),
                     F.col("payload.num_docks_available").cast("int").alias("docks_available")))
        return b.join(F.broadcast(self.lookup), "station_id", "left")

    def trains(self, df):
        m = self.parse(df, "mbta")
        t = m.select(F.col("event_time").cast("timestamp").alias("event_time"),
                     F.col("snapshot_size").cast("int").alias("snapshot_size"),
                     F.col("payload.trip_update.trip.trip_id").alias("trip_id"),
                     F.col("payload.trip_update.trip.direction_id").cast("int").alias("direction_id"),
                     F.col("payload.trip_update.trip.schedule_relationship").alias("trip_schedule_relationship"),
                     F.explode_outer("payload.trip_update.stop_time_update").alias("u"))
        t = t.select("event_time", "snapshot_size", "trip_id", "direction_id", "trip_schedule_relationship",
                     F.col("u.stop_id").alias("stop_id"),
                     F.timestamp_seconds(F.col("u.arrival.time")).alias("arrival_time"),
                     F.timestamp_seconds(F.col("u.departure.time")).alias("departure_time"),
                     F.col("u.schedule_relationship").alias("stop_schedule_relationship"))
        p = self.platforms.withColumnRenamed("platform_stop_id", "stop_id")
        return t.join(F.broadcast(p), "stop_id", "left")

    def weather(self, df):
        m = self.parse(df, "weather")
        w = m.select(F.col("event_time").cast("timestamp").alias("event_time"),
                     F.col("payload.properties.temperature.value").cast("double").alias("temp_c"),
                     F.col("payload.properties.presentWeather").alias("presentWeather"),
                     F.col("payload.properties.textDescription").alias("textDescription"))
        return w.withColumn("precipitation", F.expr(self.precipitation)).drop("presentWeather", "textDescription")


def wait_for_replay(runs, after, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        run = runs.find_one({"started_at": {"$gte": after}}, sort=[("started_at", -1)])
        if run:
            return run
        time.sleep(0.5)
    raise SystemExit("no replay run started")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--state-set", default="replay")
    ap.add_argument("--output", default="station_conditions_replay")
    ap.add_argument("--wait", type=int, default=300, help="seconds to wait for a replay to start")
    ap.add_argument("--max-offsets", type=int, default=0, help="maxOffsetsPerTrigger, 0 = no limit")
    ap.add_argument("--report", default="/tmp/wj_bench.json")
    args = ap.parse_args()

    spark = session()
    url, user, password = PipelineUtils.project_jdbc()
    cfg = WindowJoinConfig()
    prep = Prep(spark, url, user, password)
    store = PostgresJoinStore(spark, url, user, password, args.state_set, args.output, cfg)
    runner = WindowJoinRunner(spark, store, cfg)

    # schemas of the prepared datasets, from an empty Kafka-shaped frame
    empty = spark.createDataFrame([], "topic string, value binary")
    pending_schema = T.StructType(list(prep.bikes(empty).select(*cfg.driver_columns).schema.fields)
                                  + [T.StructField(HASH, T.StringType())])
    weather_schema = T.StructType([T.StructField("w_time", T.TimestampType())]
                                  + [prep.weather(empty).schema[c] for c in cfg.weather_columns])

    # a replay run starts clean: checkpoint, state and output
    checkpoint = f"/tmp/wj-checkpoints/{args.state_set}"
    shutil.rmtree(checkpoint, ignore_errors=True)
    store.ensure_tables(pending_schema, weather_schema, runner.output_schema(pending_schema, weather_schema))
    store.clear()
    runner.start(pending_schema, weather_schema)

    runs = MongoClient(os.environ["MONGO_URI"] + "/?authSource=admin")["datafusion"]["replay_runs"]
    ready = now().strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"READY {ready}: start the replay now", flush=True)
    run = wait_for_replay(runs, ready, args.wait)
    print(f"replay {run['run_id']} at speed {run['speed']}, window {run['window_utc']}", flush=True)

    batches = []

    def on_batch(df, batch_id):
        t0 = time.monotonic()
        started = now()
        df = df.select("topic", "value").persist()
        counts = {r["topic"]: r["count"] for r in df.groupBy("topic").count().collect()}
        batch = Batch(
            bikes=prep.bikes(df) if counts.get(TOPICS["bikes"]) else None,
            trains=prep.trains(df) if counts.get(TOPICS["mbta"]) else None,
            weather=prep.weather(df) if counts.get(TOPICS["weather"]) else None,
        )
        timing = runner.process(batch, batch_id) or {}
        df.unpersist()
        rec = {"batch_id": batch_id, "started": started.isoformat(), "total_s": round(time.monotonic() - t0, 2),
               "messages": {s: counts.get(t, 0) for s, t in TOPICS.items()}, **timing}
        batches.append(rec)
        print(json.dumps(rec), flush=True)

    reader = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "rk-kafka:29093")
              .option("subscribe", ",".join(TOPICS.values())).option("startingOffsets", "earliest"))
    if args.max_offsets:
        reader = reader.option("maxOffsetsPerTrigger", args.max_offsets)
    query = (reader.load().writeStream.foreachBatch(on_batch)
             .option("checkpointLocation", checkpoint).start())

    while True:
        run = runs.find_one({"run_id": run["run_id"]})
        if run["status"] != "running":
            break
        time.sleep(0.5)
    finished = datetime.fromisoformat(run["finished_at"].replace("Z", "+00:00"))
    query.processAllAvailable()
    drained = now()
    query.stop()

    report = {"run": {k: run[k] for k in ("run_id", "speed", "window_utc", "started_at", "finished_at", "counts")},
              "drain_after_replay_s": round((drained - finished).total_seconds(), 1), "batches": batches}
    with open(args.report, "w") as f:
        json.dump(report, f, indent=1, default=str)
    print(f"replay finished {run['finished_at']}, last batch done {drained.isoformat()}, "
          f"drain {report['drain_after_replay_s']} s", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
