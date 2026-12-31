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
    """Large state in Spark, small state in Python.

    pending: DataFrame of driver rows not yet settled, plus HASH of the last
             returned row (or null).
    predictions: DataFrame of snapshot_time, trip_id, stop_id, parent_stop_id,
                 direction_id, predicted_at (only rows that can give a wait).
    trips: {snapshot epoch: {"size": snapshot_size, "trips": {trip_id: trip_status}}},
           every trip whether or not it has stops.
    weather: {observation epoch: {weather column: value}}.
    weather_schema: StructType of the weather columns (types for the output).
    pending_times: epochs of the bike snapshots in `pending`.
    meta: max_bike, max_mbta, max_weather, settled_through (epoch seconds or None)."""

    pending: object = None
    predictions: object = None
    trips: dict = field(default_factory=dict)
    weather: dict = field(default_factory=dict)
    weather_schema: object = None
    pending_times: frozenset = frozenset()
    meta: dict = field(default_factory=lambda: {
        "max_bike": None, "max_mbta": None, "max_weather": None, "settled_through": None})
    prediction_unions: int = 0      # unions since predictions was last materialized

    def snapshots(self):
        """{snapshot epoch: (snapshot_size, trips_seen, is_full)}"""
        return {s: (v["size"], len(v["trips"]), _is_full(v)) for s, v in self.trips.items()}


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
    # What changed in the state, so a store can write only the differences:
    # trips: [(epoch, trip_id, size, status)] new; snapshots: [(epoch, size, seen, full)] to upsert;
    # weather: [(epoch, {column: value})] new; predictions: DataFrame of new rows;
    # pending: DataFrame of rows to upsert;
    # prune: {"pending_through", "trains_before", "weather_before"} (epoch seconds or None)
    changes: dict = field(default_factory=dict)


# ---------- schemas of the state tables ----------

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
PRED_KEY = ["snapshot_time", "trip_id", "stop_id"]
MATERIALIZE_EVERY = 8   # predictions: union pieces before it is copied into one


def _secs(td):
    return int(td.total_seconds())


def _is_full(snap):
    return snap["size"] is not None and len(snap["trips"]) >= snap["size"]


def _col_or_null(df, name, dtype="string"):
    return F.col(name) if name and name in df.columns else F.lit(None).cast(dtype)


def _max(a, b):
    vals = [v for v in (a, b) if v is not None]
    return max(vals) if vals else None


def _materialize(df, cfg):
    return df.localCheckpoint(eager=True) if cfg.checkpoint_state else df


def _in_times(column, epochs):
    return F.unix_seconds(F.col(column)).isin(*sorted(epochs))


# ---------- the step ----------

def step(spark, state, batch, cfg=WindowJoinConfig()):
    meta_old = dict(state.meta)
    meta = dict(meta_old)
    changes = {}
    stats = {"late_bike_rows": 0}
    t_col, key = cfg.driver_time, cfg.driver_key
    age, timeout, lookback = _secs(cfg.max_snapshot_age), _secs(cfg.train_timeout), _secs(cfg.weather_lookback)
    wcols = list(cfg.weather_columns)

    # ---- weather (small: kept in Python) ----
    weather = dict(state.weather)
    weather_schema = state.weather_schema
    new_weather_times = []
    if batch.weather is not None:
        wdf = batch.weather.select(F.unix_seconds(F.col(cfg.weather_time).cast("timestamp")).alias("_w"),
                                   *[_col_or_null(batch.weather, c).alias(c) for c in wcols])
        if weather_schema is None:
            weather_schema = T.StructType([wdf.schema[c] for c in wcols])
        new = {}
        for r in wdf.collect():
            w = r["_w"]
            if w is not None and w not in weather and w not in new:
                new[w] = {c: r[c] for c in wcols}
        weather.update(new)
        new_weather_times = sorted(new)
        changes["weather"] = [(w, new[w]) for w in new_weather_times]
        if new_weather_times:
            meta["max_weather"] = _max(meta["max_weather"], new_weather_times[-1])

    # ---- trains: trip counts in Python, predictions in Spark ----
    trips = dict(state.trips)
    predictions = state.predictions
    prediction_unions = state.prediction_unions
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
        trip_rows = (rows.select(F.unix_seconds("snapshot_time").alias("s"), "trip_id", "snapshot_size",
                                 "trip_status").dropDuplicates(["s", "trip_id"]).collect())
        touched, copied, new_trips = set(), set(), []
        was_full = {}
        for s, trip, size, status in trip_rows:
            if s not in touched:
                touched.add(s)
                was_full[s] = s in trips and _is_full(trips[s])
            if s not in copied:
                old = trips.get(s, {"size": None, "trips": {}})
                trips[s] = {"size": old["size"], "trips": dict(old["trips"])}
                copied.add(s)
            snap = trips[s]
            if trip not in snap["trips"]:
                snap["trips"][trip] = status
                new_trips.append((s, trip, size, status))
                snap["size"] = _max(snap["size"], size)
        newly_full = sorted(s for s in touched if _is_full(trips[s]) and not was_full[s])
        changes["trips"] = new_trips
        changes["snapshots"] = [(s, trips[s]["size"], len(trips[s]["trips"]), _is_full(trips[s]))
                                for s in sorted(touched)]
        if touched:
            meta["max_mbta"] = _max(meta["max_mbta"], max(touched))

        usable = (
            F.col("predicted_at").isNotNull() & F.col("parent_stop_id").isNotNull() & F.col("stop_id").isNotNull()
            & F.col("direction_id").isNotNull()
            & ~F.coalesce(F.col("trip_status"), F.lit("")).isin(*cfg.skip_trip_values)
            & ~F.coalesce(F.col("stop_status"), F.lit("")).isin(*cfg.skip_stop_values)
        )
        new_preds = (rows.filter(usable)
                     .select("snapshot_time", "trip_id", "stop_id", "parent_stop_id", "direction_id", "predicted_at")
                     .dropDuplicates(PRED_KEY))
        seen_before = [s for s in touched if s in state.trips]
        if seen_before and predictions is not None:
            new_preds = new_preds.join(
                predictions.filter(_in_times("snapshot_time", seen_before)).select(*PRED_KEY), PRED_KEY, "left_anti")
        new_preds = _materialize(new_preds, cfg)
        changes["predictions"] = new_preds
        if predictions is None:
            predictions = new_preds
        else:
            predictions = predictions.unionByName(new_preds)
            prediction_unions += 1

    # ---- bikes ----
    pending = state.pending
    pending_times = set(state.pending_times)
    new_bike_times, new_bikes_df = [], None
    if batch.bikes is not None:
        b = (batch.bikes.select(*[F.col(c) for c in cfg.driver_columns])
             .withColumn(t_col, F.col(t_col).cast("timestamp"))
             .dropDuplicates([key, t_col]))
        per_time = {r[0]: r[1] for r in b.groupBy(F.unix_seconds(F.col(t_col))).count().collect() if r[0] is not None}
        floor, settled_old = meta_old["max_bike"], meta_old["settled_through"]
        keep = []
        for e, n in per_time.items():
            if floor is not None and e < floor and e not in pending_times:
                stats["late_bike_rows"] += n      # older than the newest bike time and not pending
            elif settled_old is None or e > settled_old:
                keep.append(e)
        if keep:
            b = b.filter(_in_times(t_col, keep))
            overlap = [e for e in keep if e in pending_times]
            if overlap:
                b = b.join(pending.filter(_in_times(t_col, overlap)).select(key, t_col), [key, t_col], "left_anti")
            b = _materialize(b.withColumn(HASH, F.lit(None).cast("string")), cfg)
            if overlap:
                new_bike_times = sorted(r[0] for r in b.select(F.unix_seconds(F.col(t_col))).distinct().collect())
            else:
                new_bike_times = sorted(keep)
            if new_bike_times:
                new_bikes_df = b
                pending = b if pending is None else pending.unionByName(b.select(*pending.columns))
                pending_times.update(new_bike_times)
                meta["max_bike"] = _max(meta["max_bike"], new_bike_times[-1])

    # ---- which bike snapshots to (re)compute ----
    def flags(m, t):
        mbta_ready = m["max_mbta"] is not None and m["max_mbta"] > t
        timed_out = m["max_bike"] is not None and m["max_bike"] >= t + timeout
        return mbta_ready, mbta_ready or timed_out

    new_set = set(new_bike_times)
    affected = []
    for t in sorted(pending_times):
        mbta_old, ready_old = flags(meta_old, t)
        mbta_new, ready_new = flags(meta, t)
        if not ready_new:
            continue
        if (t in new_set or mbta_old != mbta_new or ready_old != ready_new
                or any(s <= t <= s + age for s in newly_full)
                or any(w <= t <= w + lookback for w in new_weather_times)):
            affected.append(t)
    stats["recomputed_times"] = len(affected)

    # ---- compute the affected rows ----
    rows_out, changed = None, None
    pending_changed = new_bikes_df is not None
    if affected:
        full_secs = sorted(s for s, v in trips.items() if _is_full(v))
        wtypes = [f.dataType for f in weather_schema.fields] if weather_schema is not None \
            else [T.StringType()] * len(wcols)
        wtimes = sorted(weather)
        decisions, snaps = [], set()
        for t in affected:
            mbta_ready, _ = flags(meta, t)
            snap = max((s for s in full_secs if t - age <= s <= t), default=None) if mbta_ready else None
            if snap is not None:
                snaps.add(snap)
            values = []
            for c in wcols:  # each column: latest observation in the window with a value for it
                found = [w for w in wtimes if t - lookback <= w <= t and weather[w][c] is not None]
                values.append(weather[found[-1]][c] if found else None)
            decisions.append((t, snap, *values))
        dec = spark.createDataFrame(decisions, T.StructType(
            [T.StructField("t_s", T.LongType()), T.StructField("snap_s", T.LongType())]
            + [T.StructField(f"_w_{c}", ty) for c, ty in zip(wcols, wtypes)]))

        base = (pending.filter(_in_times(t_col, affected))
                .withColumn("t_s", F.unix_seconds(F.col(t_col))).join(F.broadcast(dec), "t_s"))
        if snaps and predictions is not None:
            preds = (predictions.filter(_in_times("snapshot_time", snaps))
                     .withColumn("snap_s", F.unix_seconds("snapshot_time")))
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
        else:
            result = base
            for name in cfg.wait_columns:
                result = result.withColumn(name, F.lit(None).cast("double"))

        out = result.select(
            *[F.col(c) for c in cfg.driver_columns],
            *[F.col(c) for c in cfg.wait_columns],
            *[F.col(f"_w_{c}").alias(c) for c in wcols],
            F.col(HASH).alias("_old_hash"),
        )
        out = out.withColumn(HASH, F.sha2(F.to_json(F.struct(*[F.col(c) for c in cfg.output_columns])), 256))
        out = _materialize(out, cfg)
        changed = out.filter(F.coalesce(F.col("_old_hash"), F.lit("")) != F.col(HASH))
        rows_out = changed.select(*cfg.output_columns)

        # remember what was returned: affected rows are replaced with their new hash
        cols = pending.columns
        pending = pending.filter(~_in_times(t_col, affected)).unionByName(out.select(*cols))
        pending_changed = True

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
    st = meta["settled_through"]
    if st is not None and any(t <= st for t in pending_times):
        pending_times = {t for t in pending_times if t > st}
        pending = pending.filter(F.unix_seconds(F.col(t_col)) > F.lit(st))
        pending_changed = True
    bound = min(pending_times) if pending_times else meta["max_bike"]
    if bound is not None:
        old_snaps = [s for s in trips if s < bound - age]
        if old_snaps:
            for s in old_snaps:
                del trips[s]
            if predictions is not None:
                predictions = predictions.filter(F.unix_seconds("snapshot_time") >= F.lit(bound - age))
                prediction_unions += 1
        for w in [w for w in weather if w < bound - lookback]:
            del weather[w]

    if pending_changed and pending is not None:
        pending = _materialize(pending, cfg)
    if predictions is not None and prediction_unions >= MATERIALIZE_EVERY:
        predictions = _materialize(predictions, cfg)
        prediction_unions = 0

    new_state = JoinState(pending=pending, predictions=predictions, trips=trips, weather=weather,
                          weather_schema=weather_schema, pending_times=frozenset(pending_times), meta=meta,
                          prediction_unions=prediction_unions)

    written = rows_out.count() if rows_out is not None else 0
    if written == 0:
        rows_out = None
    upsert = []
    if rows_out is not None:
        upsert.append(changed.select(*pending.columns))
    if new_bikes_df is not None:
        rest = new_bikes_df.filter(~_in_times(t_col, affected)) if affected else new_bikes_df
        upsert.append(rest.select(*pending.columns))
    if upsert:
        changes["pending"] = upsert[0] if len(upsert) == 1 else upsert[0].unionByName(upsert[1])
    changes["prune"] = {
        "pending_through": st,
        "trains_before": bound - age if bound is not None else None,
        "weather_before": bound - lookback if bound is not None else None,
    }
    stats.update({
        "written_rows": written,
        "pending_rows": len(pending_times) and new_state.pending.count(),
        "settled_through": st,
    })
    return StepResult(new_state, rows_out, stats, changes)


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
