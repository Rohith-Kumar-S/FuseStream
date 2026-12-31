"""Time window join, streaming side (plan Step 5c): join state in PostgreSQL.

`PostgresJoinStore` keeps one set of join state tables per `state_set` (live or
replay) and the output table. `WindowJoinRunner.process(bikes, trains, weather,
batch_id)` is what foreachBatch calls with one micro-batch's prepared rows.

- The runner keeps the state in memory between batches and loads it from
  PostgreSQL only when it starts, so a Spark restart continues where it was.
- Each batch writes only what changed: new rows, upserts and prunes, together
  with the output upsert and the batch id, in one transaction.
- A batch id at or below the last committed one is skipped, so a batch that
  Spark runs again after a crash changes nothing.
- Keys are made unique within the batch before every upsert (item 21).
"""

import logging
import time

import pyspark.sql.functions as F
from pyspark.sql import types as T

from window_join import HASH, PREDICTIONS, SNAPSHOTS, TRIPS, Batch, JoinState, WindowJoinConfig, step

log = logging.getLogger("window_join")

PG_TYPES = {
    T.TimestampType: "timestamptz", T.StringType: "text", T.DoubleType: "double precision",
    T.FloatType: "real", T.IntegerType: "integer", T.LongType: "bigint", T.BooleanType: "boolean",
    T.ShortType: "smallint",
}

META = "wj_meta"
TABLES = {  # state table -> key columns (state_set is added to every key)
    "pending": ("wj_pending_bikes", None),          # key from the config
    "trips": ("wj_train_trips", ("snapshot_time", "trip_id")),
    "snapshots": ("wj_train_snapshots", ("snapshot_time",)),
    "predictions": ("wj_train_predictions", ("snapshot_time", "trip_id", "stop_id")),
    "weather": ("wj_weather", ("w_time",)),
}


def pg_type(dtype):
    for cls, name in PG_TYPES.items():
        if isinstance(dtype, cls):
            return name
    raise ValueError(f"no PostgreSQL type for {dtype}")


def ddl(table, schema, key, with_state_set=True):
    cols = (["state_set text NOT NULL"] if with_state_set else []) + [
        f'"{f.name}" {pg_type(f.dataType)}' + (" NOT NULL" if f.name in key else "") for f in schema.fields]
    pk = (["state_set"] if with_state_set else []) + list(key)
    return f"CREATE TABLE IF NOT EXISTS {table} ({', '.join(cols)}, PRIMARY KEY ({', '.join(pk)}))"


class PostgresJoinStore:
    def __init__(self, spark, url, user, password, state_set, output_table, cfg=WindowJoinConfig()):
        self.spark, self.url, self.user, self.password = spark, url, user, password
        self.state_set, self.output_table, self.cfg = state_set, output_table, cfg
        self.keys = {name: (key or (cfg.driver_key, cfg.driver_time)) for name, (_, key) in TABLES.items()}
        self.tables = {name: table for name, (table, _) in TABLES.items()}

    # ---------- connection ----------

    def connect(self):
        props = self.spark._jvm.java.util.Properties()
        props.setProperty("user", self.user)
        props.setProperty("password", self.password)
        return self.spark._jvm.org.postgresql.Driver().connect(self.url, props)

    @staticmethod
    def execute(conn, statements):
        stmt = conn.createStatement()
        try:
            for sql in statements:
                stmt.execute(sql)
        finally:
            stmt.close()

    @staticmethod
    def query(conn, sql):
        stmt = conn.createStatement()
        try:
            rs = stmt.executeQuery(sql)
            meta = rs.getMetaData()
            n = meta.getColumnCount()
            out = []
            while rs.next():
                out.append({meta.getColumnName(i): rs.getObject(i) for i in range(1, n + 1)})
            return out
        finally:
            stmt.close()

    def _q(self, value):
        return "'" + str(value).replace("'", "''") + "'"

    def _lit(self, v):
        if v is None:
            return "NULL"
        if isinstance(v, bool):
            return "TRUE" if v else "FALSE"
        if isinstance(v, (int, float)):
            return repr(v)
        return self._q(v)

    def _values_sql(self, table, columns, rows, key, update):
        """Multi-row INSERT ... ON CONFLICT for small Python-side state. rows: tuples of SQL literals."""
        cols = ", ".join(f'"{c}"' for c in columns)
        keys = ", ".join(f'"{k}"' for k in key)
        sets = ", ".join(f'"{c}" = EXCLUDED."{c}"' for c in columns if c not in key)
        action = f"DO UPDATE SET {sets}" if update else "DO NOTHING"
        out = []
        for i in range(0, len(rows), 1000):
            values = ", ".join("(" + ", ".join(r) + ")" for r in rows[i:i + 1000])
            out.append(f"INSERT INTO {table} ({cols}) VALUES {values} ON CONFLICT ({keys}) {action}")
        return out

    # ---------- tables ----------

    def output_schema(self, driver_schema):
        fields = [driver_schema[c] for c in self.cfg.driver_columns]
        fields += [T.StructField(c, T.DoubleType()) for c in self.cfg.wait_columns]
        return T.StructType(fields)

    def ensure_tables(self, pending_schema, weather_schema, output_schema):
        schemas = {"pending": pending_schema, "trips": TRIPS, "snapshots": SNAPSHOTS,
                   "predictions": PREDICTIONS, "weather": weather_schema}
        stmts = [ddl(self.tables[n], schemas[n], self.keys[n]) for n in schemas]
        stmts.append(f"CREATE TABLE IF NOT EXISTS {META} (state_set text PRIMARY KEY, max_bike bigint, "
                     "max_mbta bigint, max_weather bigint, settled_through bigint, last_batch_id bigint)")
        stmts.append(ddl(self.output_table, output_schema, (self.cfg.driver_key, self.cfg.driver_time),
                         with_state_set=False))
        # staging tables have the same columns, no key (duplicates are removed when they're merged)
        for n in schemas:
            stmts += [f"CREATE TABLE IF NOT EXISTS {self.staging(self.tables[n])} "
                      f"(LIKE {self.tables[n]} INCLUDING DEFAULTS)"]
        stmts.append(f"CREATE TABLE IF NOT EXISTS {self.staging(self.output_table)} "
                     f"(LIKE {self.output_table} INCLUDING DEFAULTS)")
        conn = self.connect()
        try:
            self.execute(conn, stmts)
            self.execute(conn, [f"ALTER TABLE {self.staging(t)} DROP CONSTRAINT IF EXISTS {self.staging(t)}_pkey"
                                for t in list(self.tables.values()) + [self.output_table]])
        finally:
            conn.close()

    def staging(self, table):
        return f"{table}_stg_{self.state_set}"

    def clear(self, keep_output=False):
        """Forget this state set. A replay run also empties its output table; a live
        run keeps the rows already written (keep_output)."""
        conn = self.connect()
        try:
            existing = {r["tablename"] for r in self.query(conn, "SELECT tablename FROM pg_tables WHERE schemaname='public'")}
            stmts = [f"DELETE FROM {t} WHERE state_set = {self._q(self.state_set)}"
                     for t in list(self.tables.values()) + [META] if t in existing]
            if self.output_table in existing and not keep_output:
                stmts.append(f"TRUNCATE {self.output_table}")
            self.execute(conn, stmts)
        finally:
            conn.close()

    # ---------- load ----------

    def load(self):
        conn = self.connect()
        try:
            existing = {r["tablename"] for r in self.query(conn, "SELECT tablename FROM pg_tables WHERE schemaname='public'")}
            meta_rows = self.query(conn, f"SELECT * FROM {META} WHERE state_set = {self._q(self.state_set)}") \
                if META in existing else []
        finally:
            conn.close()
        state = JoinState()
        last_batch = None
        if meta_rows:
            m = meta_rows[0]
            to_int = lambda v: None if v is None else int(v)
            state.meta = {k: to_int(m[k]) for k in ("max_bike", "max_mbta", "max_weather", "settled_through")}
            last_batch = to_int(m["last_batch_id"])
        read = lambda table: (
            self.spark.read.format("jdbc").option("url", self.url).option("user", self.user)
            .option("password", self.password).option("driver", "org.postgresql.Driver")
            .option("query", f"SELECT * FROM {table} WHERE state_set = {self._q(self.state_set)}")
            .load().drop("state_set"))
        t = self.cfg.driver_time
        if self.tables["pending"] in existing:
            state.pending = read(self.tables["pending"]).localCheckpoint(eager=True)
            state.pending_times = frozenset(
                r[0] for r in state.pending.select(F.unix_seconds(F.col(t))).distinct().collect())
        if self.tables["predictions"] in existing:
            p = read(self.tables["predictions"])
            for f in PREDICTIONS.fields:
                p = p.withColumn(f.name, F.col(f.name).cast(f.dataType))
            state.predictions = p.select(*PREDICTIONS.fieldNames()).localCheckpoint(eager=True)
        if self.tables["trips"] in existing:
            for r in read(self.tables["trips"]).select(
                    F.unix_seconds("snapshot_time"), "trip_id", "snapshot_size", "trip_status").collect():
                snap = state.trips.setdefault(r[0], {"size": None, "trips": {}})
                snap["trips"][r[1]] = r[3]
                if r[2] is not None:
                    snap["size"] = r[2] if snap["size"] is None else max(snap["size"], r[2])
        if self.tables["weather"] in existing:
            wcols = list(self.cfg.weather_columns)
            for r in read(self.tables["weather"]).select(F.unix_seconds("w_time"), *wcols).collect():
                state.weather[r[0]] = {c: r[c] for c in wcols}
        return state, last_batch

    # ---------- save ----------

    def _stage(self, table, df):
        (df.withColumn("state_set", F.lit(self.state_set)) if table != self.output_table else df) \
            .write.format("jdbc").option("url", self.url).option("user", self.user) \
            .option("password", self.password).option("driver", "org.postgresql.Driver") \
            .option("dbtable", self.staging(table)).mode("append").save()

    def _merge_sql(self, table, columns, key, update=True):
        cols = ", ".join(f'"{c}"' for c in columns)
        keys = ", ".join(f'"{k}"' for k in key)
        sets = ", ".join(f'"{c}" = EXCLUDED."{c}"' for c in columns if c not in key)
        action = f"DO UPDATE SET {sets}" if update and sets else "DO NOTHING"
        # DISTINCT ON: PostgreSQL refuses an upsert that touches the same row twice
        return (f"INSERT INTO {table} ({cols}) SELECT DISTINCT ON ({keys}) {cols} FROM {self.staging(table)} "
                f"ORDER BY {keys} ON CONFLICT ({keys}) {action}")

    def save(self, changes, rows, meta, batch_id):
        """Write one batch's changes and output rows in one transaction."""
        staged = []
        for name in ("predictions", "pending"):
            df = changes.get(name)
            if df is not None:
                self._stage(self.tables[name], df)
                staged.append((name, df.columns))
        if rows is not None:
            self._stage(self.output_table, rows)
        st = self._q(self.state_set)
        stmts = []
        for name, columns in staged:
            key = ["state_set"] + list(self.keys[name])
            stmts.append(self._merge_sql(self.tables[name], ["state_set"] + columns, key,
                                         update=name in ("snapshots", "pending")))
        if rows is not None:
            stmts.append(self._merge_sql(self.output_table, rows.columns,
                                         [self.cfg.driver_key, self.cfg.driver_time]))
        # small state kept in Python: written as SQL values (already unique per key)
        ts = lambda e: f"to_timestamp({int(e)})"
        if changes.get("trips"):
            stmts += self._values_sql(
                self.tables["trips"], ["state_set", "snapshot_time", "trip_id", "snapshot_size", "trip_status"],
                [(st, ts(s), self._lit(trip), self._lit(size), self._lit(status))
                 for s, trip, size, status in changes["trips"]],
                ["state_set", "snapshot_time", "trip_id"], update=False)
        if changes.get("snapshots"):
            stmts += self._values_sql(
                self.tables["snapshots"], ["state_set", "snapshot_time", "snapshot_size", "trips_seen", "is_full"],
                [(st, ts(s), self._lit(size), self._lit(seen), self._lit(full))
                 for s, size, seen, full in changes["snapshots"]],
                ["state_set", "snapshot_time"], update=True)
        if changes.get("weather"):
            wcols = list(self.cfg.weather_columns)
            stmts += self._values_sql(
                self.tables["weather"], ["state_set", "w_time"] + wcols,
                [(st, ts(w), *[self._lit(vals[c]) for c in wcols]) for w, vals in changes["weather"]],
                ["state_set", "w_time"], update=False)
        prune = changes.get("prune", {})
        before = lambda col, v: f"{col} < to_timestamp({int(v)})"
        if prune.get("pending_through") is not None:
            stmts.append(f"DELETE FROM {self.tables['pending']} WHERE state_set = {st} AND "
                         f"\"{self.cfg.driver_time}\" <= to_timestamp({int(prune['pending_through'])})")
        if prune.get("trains_before") is not None:
            for n in ("trips", "snapshots", "predictions"):
                stmts.append(f"DELETE FROM {self.tables[n]} WHERE state_set = {st} AND "
                             + before("snapshot_time", prune["trains_before"]))
        if prune.get("weather_before") is not None:
            stmts.append(f"DELETE FROM {self.tables['weather']} WHERE state_set = {st} AND "
                         + before("w_time", prune["weather_before"]))
        v = lambda x: "NULL" if x is None else str(int(x))
        stmts.append(
            f"INSERT INTO {META} VALUES ({st}, {v(meta['max_bike'])}, {v(meta['max_mbta'])}, "
            f"{v(meta['max_weather'])}, {v(meta['settled_through'])}, {int(batch_id)}) ON CONFLICT (state_set) "
            "DO UPDATE SET max_bike = EXCLUDED.max_bike, max_mbta = EXCLUDED.max_mbta, "
            "max_weather = EXCLUDED.max_weather, settled_through = EXCLUDED.settled_through, "
            "last_batch_id = EXCLUDED.last_batch_id")
        stmts += [f"TRUNCATE {self.staging(self.tables[n])}" for n, _ in staged]
        if rows is not None:
            stmts.append(f"TRUNCATE {self.staging(self.output_table)}")
        conn = self.connect()
        try:
            conn.setAutoCommit(False)
            try:
                self.execute(conn, stmts)
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        finally:
            conn.close()

    def truncate_staging(self):
        conn = self.connect()
        try:
            self.execute(conn, [f"TRUNCATE {self.staging(t)}" for t in list(self.tables.values()) + [self.output_table]])
        finally:
            conn.close()


class WindowJoinRunner:
    """Holds the state between micro-batches; process() is called from foreachBatch."""

    def __init__(self, spark, store, cfg=WindowJoinConfig()):
        self.spark, self.store, self.cfg = spark, store, cfg
        self.state, self.last_batch = None, None
        self.timings = []

    def start(self, pending_schema, weather_schema):
        self.store.ensure_tables(pending_schema, weather_schema, self.output_schema(pending_schema, weather_schema))
        self.store.truncate_staging()       # left over from a crash mid-batch
        self.state, self.last_batch = self.store.load()
        self.state.weather_schema = T.StructType([weather_schema[c] for c in self.cfg.weather_columns])

    def output_schema(self, pending_schema, weather_schema):
        weather = [weather_schema[c] for c in self.cfg.weather_columns]
        return T.StructType(list(self.store.output_schema(pending_schema).fields) + weather)

    def process(self, batch, batch_id):
        if self.last_batch is not None and batch_id <= self.last_batch:
            log.info("batch %s already committed, skipped", batch_id)
            return None
        t0 = time.monotonic()
        res = step(self.spark, self.state, batch, self.cfg)
        t1 = time.monotonic()
        self.store.save(res.changes, res.rows, res.state.meta, batch_id)
        t2 = time.monotonic()
        self.state, self.last_batch = res.state, batch_id
        timing = {"batch_id": batch_id, "join_s": round(t1 - t0, 2), "save_s": round(t2 - t1, 2), **res.stats}
        self.timings.append(timing)
        return timing


# ---------- the time window fusion in a pipeline ----------

ROLE_COL, ROW_COL = "_wj_role", "_wj_row"
ROLES = ("bikes", "trains", "weather")
ROLE_LABELS = {"bikes": "Bike snapshots (drives the join)", "trains": "Train predictions", "weather": "Weather"}


def role_columns(cfg=WindowJoinConfig()):
    """{role: (required columns, optional columns)}"""
    trains_optional = (cfg.train_platform, cfg.train_stop, cfg.train_direction, cfg.train_arrival,
                       cfg.train_departure, cfg.train_trip_status, cfg.train_stop_status)
    return {
        "bikes": (tuple(cfg.driver_columns), ()),
        "trains": ((cfg.train_time, cfg.train_trip, cfg.train_size), trains_optional),
        "weather": ((cfg.weather_time,) + tuple(cfg.weather_columns), ()),
    }


def check_role_columns(role, columns, cfg=WindowJoinConfig()):
    """-> (missing required columns, missing optional columns)"""
    required, optional = role_columns(cfg)[role]
    return [c for c in required if c not in columns], [c for c in optional if c not in columns]


def tag_streams(dfs, cfg=WindowJoinConfig()):
    """Pack the three prepared datasets into one stream: (role, JSON row).

    One streaming query then reads all three sources, so every micro-batch holds
    whatever arrived from each of them. Returns (union DataFrame, {role: schema})."""
    parts, schemas = [], {}
    for role in ROLES:
        df = dfs[role]
        missing, _ = check_role_columns(role, df.columns, cfg)
        if missing:
            raise ValueError(f"time window: the {role} dataset has no column(s) {missing}")
        required, optional = role_columns(cfg)[role]
        cols = list(required) + [c for c in optional if c in df.columns]
        df = df.select(*cols)
        schemas[role] = df.schema
        parts.append(df.select(F.lit(role).alias(ROLE_COL), F.to_json(F.struct(*cols)).alias(ROW_COL)))
    return parts[0].unionByName(parts[1]).unionByName(parts[2]), schemas


class TimeWindowSink:
    """foreachBatch target of a time window fusion: unpacks the roles, runs the
    join step and writes state and output to PostgreSQL."""

    def __init__(self, spark, schemas, url, user, password, state_set, output_table, cfg=WindowJoinConfig()):
        self.spark, self.schemas, self.cfg = spark, schemas, cfg
        self.store = PostgresJoinStore(spark, url, user, password, state_set, output_table, cfg)
        self.runner = WindowJoinRunner(spark, self.store, cfg)
        bikes = schemas["bikes"]
        fields = [T.StructField(f.name, T.TimestampType()) if f.name == cfg.driver_time else f
                  for f in (bikes[c] for c in cfg.driver_columns)]
        self.pending_schema = T.StructType(fields + [T.StructField(HASH, T.StringType())])
        self.weather_schema = T.StructType([T.StructField("w_time", T.TimestampType())]
                                           + [schemas["weather"][c] for c in cfg.weather_columns])

    def prepare(self, clear=False, keep_output=False):
        out = self.runner.output_schema(self.pending_schema, self.weather_schema)
        self.store.ensure_tables(self.pending_schema, self.weather_schema, out)
        if clear:
            self.store.clear(keep_output=keep_output)
        self.runner.start(self.pending_schema, self.weather_schema)

    def parse(self, df, role):
        return (df.filter(F.col(ROLE_COL) == role)
                .select(F.from_json(F.col(ROW_COL), self.schemas[role]).alias("r")).select("r.*"))

    def __call__(self, df, batch_id):
        df = df.persist()
        try:
            present = {r[0] for r in df.select(ROLE_COL).distinct().collect()}
            batch = Batch(**{role: self.parse(df, role) if role in present else None for role in ROLES})
            timing = self.runner.process(batch, batch_id)
            if timing:
                log.info("time window batch %s", timing)
                print(f"time window batch {timing}", flush=True)
        finally:
            df.unpersist()
