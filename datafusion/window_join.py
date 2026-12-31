"""Time window join (plan Step 5): one micro-batch step as a pure function.

`step(spark, state, batch, cfg)` takes the join state and one batch of new bike,
train and weather rows (static DataFrames) and returns the new state, the output
rows that changed, and stats. Part 5c keeps the state in PostgreSQL and calls
this from foreachBatch; here it touches no database and no stream.

Rules (plan Step 5, items 1 to 17):
- The bike snapshot drives. One output row per station per bike `event_time`.
- Trains: the newest full MBTA snapshot at or before the bike time, at most
  `max_snapshot_age` old. Within it, the soonest prediction after the bike time
  at the station's `nearest_stop`, per direction. Wait = that minus the bike time,
  in minutes, rounded to 0.1. Canceled trips and skipped stops are skipped.
- A snapshot is full when its distinct trip IDs reach `snapshot_size`.
- A bike snapshot is joined only after an MBTA message newer than it has
  arrived, or once the newest bike time is `train_timeout` past it (then the
  waits are empty).
- Weather: for each weather column separately, the latest observation from the
  `weather_lookback` before the bike time that has a value for that column, so
  two columns can come from different observations. Not waited for.
- Revisions: when a record arrives that a written row should have used, the row
  is recomputed and returned again. A bike snapshot is settled once an MBTA
  message and a weather observation newer than it have arrived, or once the
  newest bike time is `settle_after` past it, and in both cases a newer bike
  snapshot has arrived.
- Only bike snapshots the batch can change are recomputed, and only rows whose
  values changed are returned. Bike rows for settled or older snapshots are late
  and dropped.

Times are handled as epoch seconds inside, so the Python time zone doesn't matter.
"""

from dataclasses import dataclass, field
from datetime import timedelta

import pyspark.sql.functions as F
from pyspark.sql import types as T

HASH = "_row_hash"


@dataclass(frozen=True)
class WindowJoinConfig:
    # driver (bike snapshots)
    driver_key: str = "station_id"
    driver_time: str = "event_time"
    driver_stop: str = "nearest_stop"
    driver_columns: tuple = (
        "event_time", "station_id", "station_name", "lat", "lon",
        "bikes_available", "docks_available", "nearest_stop", "stop_distance_m",
    )
    # train snapshot source (one row per trip and stop, after Explode with empty lists kept)
    train_time: str = "event_time"
    train_trip: str = "trip_id"
    train_size: str = "snapshot_size"
    train_platform: str = "stop_id"
    train_stop: str = "parent_stop_id"
    train_direction: str = "direction_id"
    train_arrival: str = "arrival_time"      # timestamp; the departure is used when it's empty
    train_departure: str = "departure_time"
    train_trip_status: str = "trip_schedule_relationship"
    train_stop_status: str = "stop_schedule_relationship"
    skip_trip_values: tuple = ("CANCELED",)
    skip_stop_values: tuple = ("SKIPPED",)
    directions: tuple = (0, 1)
    wait_prefix: str = "next_train_min_"
    max_snapshot_age: timedelta = timedelta(minutes=5)
    train_timeout: timedelta = timedelta(minutes=5)
    # latest-record source (weather)
    weather_time: str = "event_time"
    weather_lookback: timedelta = timedelta(hours=2)
    weather_columns: tuple = ("temp_c", "precipitation")
    # state
    settle_after: timedelta = timedelta(hours=2)
    checkpoint_state: bool = True  # break lineage between steps (long runs in tests)

    @property
    def wait_columns(self):
        return tuple(f"{self.wait_prefix}{d}" for d in self.directions)

    @property
    def output_columns(self):
        return tuple(self.driver_columns) + self.wait_columns + tuple(self.weather_columns)


@dataclass
class JoinState:
    """pending: driver rows not yet settled, plus HASH of the last returned row (or null).
    trips: snapshot_time, trip_id, snapshot_size, trip_status (every trip, stops or not).
    snapshots: snapshot_time, snapshot_size, trips_seen, is_full.
    predictions: snapshot_time, trip_id, stop_id, parent_stop_id, direction_id, predicted_at
                 (only rows that can give a wait).
    weather: w_time plus the weather columns.
    meta: max_bike, max_mbta, max_weather, settled_through (epoch seconds or None).
    Times in the frames are timestamps; snapshot_time and w_time too."""

    pending: object = None
    trips: object = None
    snapshots: object = None
    predictions: object = None
    weather: object = None
    meta: dict = field(default_factory=lambda: {
        "max_bike": None, "max_mbta": None, "max_weather": None, "settled_through": None})


@dataclass
class Batch:
    bikes: object = None
    trains: object = None
    weather: object = None


@dataclass
class StepResult:
    state: JoinState
    rows: object        # DataFrame of output_columns, one row per changed (station, time)
    stats: dict


# ---------- schemas of the state frames ----------

TRIPS = T.StructType([
    T.StructField("snapshot_time", T.TimestampType()), T.StructField("trip_id", T.StringType()),
    T.StructField("snapshot_size", T.IntegerType()), T.StructField("trip_status", T.StringType())])
SNAPSHOTS = T.StructType([
    T.StructField("snapshot_time", T.TimestampType()), T.StructField("snapshot_size", T.IntegerType()),
    T.StructField("trips_seen", T.LongType()), T.StructField("is_full", T.BooleanType())])
PREDICTIONS = T.StructType([
    T.StructField("snapshot_time", T.TimestampType()), T.StructField("trip_id", T.StringType()),
    T.StructField("stop_id", T.StringType()), T.StructField("parent_stop_id", T.StringType()),
    T.StructField("direction_id", T.IntegerType()), T.StructField("predicted_at", T.TimestampType())])


def _secs(td):
    return int(td.total_seconds())


def _col_or_null(df, name, dtype="string"):
    return F.col(name) if name and name in df.columns else F.lit(None).cast(dtype)


def _empty(spark, schema):
    return spark.createDataFrame([], schema)


def _max(a, b):
    vals = [v for v in (a, b) if v is not None]
    return max(vals) if vals else None


def _epochs(df, column):
    """Distinct values of a timestamp column as sorted epoch seconds."""
    return sorted(r[0] for r in df.select(F.unix_seconds(F.col(column))).distinct().collect() if r[0] is not None)


def _materialize(df, cfg):
    return df.localCheckpoint(eager=True) if cfg.checkpoint_state else df


# ---------- the step ----------

def step(spark, state, batch, cfg=WindowJoinConfig()):
    meta_old = dict(state.meta)
    meta = dict(meta_old)
    stats = {"late_bike_rows": 0}
    t_col, key = cfg.driver_time, cfg.driver_key

    # ---- weather ----
    weather = state.weather
    new_weather_times = []
    if batch.weather is not None:
        w = batch.weather.select(
            F.col(cfg.weather_time).cast("timestamp").alias("w_time"),
            *[_col_or_null(batch.weather, c).alias(c) for c in cfg.weather_columns],
        ).filter(F.col("w_time").isNotNull())
        if weather is not None:
            w = w.join(weather.select("w_time"), "w_time", "left_anti")
        w = w.dropDuplicates(["w_time"])
        new_weather_times = _epochs(w, "w_time")
        weather = w if weather is None else weather.unionByName(w)
        if new_weather_times:
            meta["max_weather"] = _max(meta["max_weather"], new_weather_times[-1])

    # ---- trains ----
    trips = state.trips if state.trips is not None else _empty(spark, TRIPS)
    snapshots = state.snapshots if state.snapshots is not None else _empty(spark, SNAPSHOTS)
    predictions = state.predictions if state.predictions is not None else _empty(spark, PREDICTIONS)
    newly_full = []
    if batch.trains is not None:
        tr = batch.trains
        rows = tr.select(
            F.col(cfg.train_time).cast("timestamp").alias("snapshot_time"),
            F.col(cfg.train_trip).cast("string").alias("trip_id"),
            F.col(cfg.train_size).cast("int").alias("snapshot_size"),
            _col_or_null(tr, cfg.train_trip_status).alias("trip_status"),
            _col_or_null(tr, cfg.train_platform).alias("stop_id"),
            _col_or_null(tr, cfg.train_stop).alias("parent_stop_id"),
            _col_or_null(tr, cfg.train_direction, "int").cast("int").alias("direction_id"),
            F.coalesce(_col_or_null(tr, cfg.train_arrival, "timestamp").cast("timestamp"),
                       _col_or_null(tr, cfg.train_departure, "timestamp").cast("timestamp")).alias("predicted_at"),
            _col_or_null(tr, cfg.train_stop_status).alias("stop_status"),
        ).filter(F.col("snapshot_time").isNotNull() & F.col("trip_id").isNotNull())

        # every trip counts toward its snapshot, with or without usable stops
        new_trips = (rows.select("snapshot_time", "trip_id", "snapshot_size", "trip_status")
                     .dropDuplicates(["snapshot_time", "trip_id"])
                     .join(trips.select("snapshot_time", "trip_id"), ["snapshot_time", "trip_id"], "left_anti"))
        usable = (
            F.col("predicted_at").isNotNull() & F.col("parent_stop_id").isNotNull() & F.col("stop_id").isNotNull()
            & F.col("direction_id").isNotNull()
            & ~F.coalesce(F.col("trip_status"), F.lit("")).isin(*cfg.skip_trip_values)
            & ~F.coalesce(F.col("stop_status"), F.lit("")).isin(*cfg.skip_stop_values)
        )
        new_preds = (rows.filter(usable)
                     .select("snapshot_time", "trip_id", "stop_id", "parent_stop_id", "direction_id", "predicted_at")
                     .dropDuplicates(["snapshot_time", "trip_id", "stop_id"])
                     .join(predictions.select("snapshot_time", "trip_id", "stop_id"),
                           ["snapshot_time", "trip_id", "stop_id"], "left_anti"))
        trips = trips.unionByName(new_trips)
        predictions = predictions.unionByName(new_preds)

        touched = rows.select("snapshot_time").distinct()
        touched_secs = _epochs(touched, "snapshot_time")
        if touched_secs:
            meta["max_mbta"] = _max(meta["max_mbta"], touched_secs[-1])
            recount = (trips.join(touched, "snapshot_time")
                       .groupBy("snapshot_time")
                       .agg(F.max("snapshot_size").cast("int").alias("snapshot_size"),
                            F.countDistinct("trip_id").alias("trips_seen"))
                       .withColumn("is_full", F.col("trips_seen") >= F.col("snapshot_size")))
            was_full = snapshots.filter("is_full").select("snapshot_time")
            newly_full = _epochs(recount.filter("is_full").join(was_full, "snapshot_time", "left_anti"),
                                 "snapshot_time")
            snapshots = snapshots.join(touched, "snapshot_time", "left_anti").unionByName(recount)

    # ---- bikes ----
    pending = state.pending
    new_bike_times = []
    if batch.bikes is not None:
        b = (batch.bikes.select(*[F.col(c) for c in cfg.driver_columns])
             .withColumn(t_col, F.col(t_col).cast("timestamp"))
             .dropDuplicates([key, t_col]))
        pending_times_before = set(_epochs(pending, t_col)) if pending is not None else set()
        # late: older than the newest bike time already seen and not still pending
        floor = meta_old["max_bike"]
        if floor is not None:
            on_time = F.unix_seconds(F.col(t_col)) >= F.lit(floor)
            if pending_times_before:
                on_time = on_time | F.unix_seconds(F.col(t_col)).isin(*sorted(pending_times_before))
            stats["late_bike_rows"] = b.filter(~on_time).count()
            b = b.filter(on_time)
        if meta_old["settled_through"] is not None:
            b = b.filter(F.unix_seconds(F.col(t_col)) > F.lit(meta_old["settled_through"]))
        b = b.withColumn(HASH, F.lit(None).cast("string"))
        if pending is not None:
            b = b.join(pending.select(key, t_col), [key, t_col], "left_anti")
        new_bike_times = _epochs(b, t_col)
        pending = b if pending is None else pending.unionByName(b)
        if new_bike_times:
            meta["max_bike"] = _max(meta["max_bike"], new_bike_times[-1])

    # ---- which bike snapshots to (re)compute ----
    pending_times = _epochs(pending, t_col) if pending is not None else []
    age, timeout, lookback = _secs(cfg.max_snapshot_age), _secs(cfg.train_timeout), _secs(cfg.weather_lookback)

    def flags(m, t):
        mbta_ready = m["max_mbta"] is not None and m["max_mbta"] > t
        timed_out = m["max_bike"] is not None and m["max_bike"] >= t + timeout
        return mbta_ready, mbta_ready or timed_out

    new_bikes = set(new_bike_times)
    affected = []
    for t in pending_times:
        mbta_old, ready_old = flags(meta_old, t)
        mbta_new, ready_new = flags(meta, t)
        if not ready_new:
            continue
        if (t in new_bikes or mbta_old != mbta_new or ready_old != ready_new
                or any(s <= t <= s + age for s in newly_full)
                or any(w <= t <= w + lookback for w in new_weather_times)):
            affected.append(t)
    stats["recomputed_times"] = len(affected)

    # ---- compute the affected rows ----
    out_schema_rows = None
    if affected:
        full_secs = _epochs(snapshots.filter("is_full"), "snapshot_time")
        wcols = list(cfg.weather_columns)
        if weather is not None:
            wtypes = [weather.schema[c].dataType for c in wcols]
            wrows = [(r[0], r) for r in weather.select(F.unix_seconds("w_time"), *wcols).collect()]
        else:
            wtypes, wrows = [T.StringType()] * len(wcols), []
        decisions = []
        for t in affected:
            mbta_ready, _ = flags(meta, t)
            snap = max((s for s in full_secs if t - age <= s <= t), default=None) if mbta_ready else None
            values = []
            for c in wcols:  # each column: latest observation in the window with a value for it
                found = [(w, r[c]) for w, r in wrows if t - lookback <= w <= t and r[c] is not None]
                values.append(max(found, key=lambda x: x[0])[1] if found else None)
            decisions.append((t, snap, *values))
        dec = spark.createDataFrame(decisions, T.StructType(
            [T.StructField("t_s", T.LongType()), T.StructField("snap_s", T.LongType())]
            + [T.StructField(f"_w_{c}", ty) for c, ty in zip(wcols, wtypes)]))

        base = pending.withColumn("t_s", F.unix_seconds(F.col(t_col))).join(F.broadcast(dec), "t_s")
        preds = predictions.withColumn("snap_s", F.unix_seconds("snapshot_time"))
        joined = base.alias("b").join(
            preds.alias("p"),
            (F.col("p.snap_s") == F.col("b.snap_s"))
            & (F.col("p.parent_stop_id") == F.col(f"b.{cfg.driver_stop}"))
            & (F.unix_seconds(F.col("p.predicted_at")) > F.col("b.t_s")),
            "left",
        )
        waits = joined.groupBy(F.col(f"b.{key}").alias(key), F.col("b.t_s").alias("t_s")).agg(*[
            F.min(F.when(F.col("p.direction_id") == d, F.unix_seconds(F.col("p.predicted_at")))).alias(f"_next_{d}")
            for d in cfg.directions
        ])
        for d, name in zip(cfg.directions, cfg.wait_columns):
            waits = waits.withColumn(name, F.round((F.col(f"_next_{d}") - F.col("t_s")) / F.lit(60.0), 1))

        result = base.join(waits.select(key, "t_s", *cfg.wait_columns), [key, "t_s"], "left")
        out = result.select(
            *[F.col(c) for c in cfg.driver_columns],
            *[F.col(c) for c in cfg.wait_columns],
            *[F.col(f"_w_{c}").alias(c) for c in cfg.weather_columns],
            F.col(HASH).alias("_old_hash"),
        )
        out = out.withColumn(HASH, F.sha2(F.to_json(F.struct(*[F.col(c) for c in cfg.output_columns])), 256))
        out = _materialize(out, cfg)
        out_schema_rows = out.filter(F.coalesce(F.col("_old_hash"), F.lit("")) != F.col(HASH))

        # remember what was returned
        new_hashes = out.select(key, t_col, F.col(HASH).alias("_new_hash"))
        pending = (pending.join(new_hashes, [key, t_col], "left")
                   .withColumn(HASH, F.coalesce(F.col("_new_hash"), F.col(HASH))).drop("_new_hash"))

    # ---- settle and prune ----
    # A newer bike snapshot must also have arrived, so every station of t is in
    # (topics are read in order). Otherwise a batch split inside a bike snapshot
    # could settle it before its last stations arrive.
    settled = [t for t in pending_times
               if meta["max_bike"] is not None and meta["max_bike"] > t
               and ((meta["max_mbta"] is not None and meta["max_mbta"] > t
                     and meta["max_weather"] is not None and meta["max_weather"] > t)
                    or meta["max_bike"] >= t + _secs(cfg.settle_after))]
    if settled:
        meta["settled_through"] = _max(meta["settled_through"], max(settled))
    if pending is not None and meta["settled_through"] is not None:
        pending = pending.filter(F.unix_seconds(F.col(t_col)) > F.lit(meta["settled_through"]))
    remaining = [t for t in pending_times if meta["settled_through"] is None or t > meta["settled_through"]]
    bound = remaining[0] if remaining else meta["max_bike"]
    if bound is not None:
        trips = trips.filter(F.unix_seconds("snapshot_time") >= F.lit(bound - age))
        predictions = predictions.filter(F.unix_seconds("snapshot_time") >= F.lit(bound - age))
        snapshots = snapshots.filter(F.unix_seconds("snapshot_time") >= F.lit(bound - age))
        if weather is not None:
            weather = weather.filter(F.unix_seconds("w_time") >= F.lit(bound - lookback))

    new_state = JoinState(
        pending=_materialize(pending, cfg) if pending is not None else None,
        trips=_materialize(trips, cfg),
        snapshots=_materialize(snapshots, cfg),
        predictions=_materialize(predictions, cfg),
        weather=_materialize(weather, cfg) if weather is not None else None,
        meta=meta,
    )
    if out_schema_rows is None:
        rows = None
    else:
        rows = out_schema_rows.select(*cfg.output_columns)
    written = rows.count() if rows is not None else 0
    if written == 0:
        rows = None
    stats.update({
        "written_rows": written,
        "pending_rows": new_state.pending.count() if new_state.pending is not None else 0,
        "settled_through": meta["settled_through"],
    })
    return StepResult(new_state, rows, stats)


def run_batches(spark, batches, cfg=WindowJoinConfig()):
    """Run several batches in order. Returns (final state, final table as {(key, time): row dict},
    list of per-step stats). The final table keeps the last row returned per key, like the upsert."""
    state, table, all_stats = JoinState(), {}, []
    for batch in batches:
        res = step(spark, state, batch, cfg)
        state = res.state
        if res.rows is not None:
            for r in res.rows.collect():
                d = r.asDict()
                table[(d[cfg.driver_key], d[cfg.driver_time])] = d
        all_stats.append(res.stats)
    return state, table, all_stats
