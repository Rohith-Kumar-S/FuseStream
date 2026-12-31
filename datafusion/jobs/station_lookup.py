"""Step 4: match each Bluebikes station to its nearest rapid transit stop.

Run inside the app container:
    docker exec datafusion-app python3 jobs/station_lookup.py
    docker exec datafusion-app python3 jobs/station_lookup.py --max-distance-m 500
    docker exec datafusion-app python3 jobs/station_lookup.py --input-dir /data/static/<dir>

Steps:
1. Download Bluebikes station_information and station_status and the MBTA GTFS zip
   into STATIC_ROOT/<UTC date>/ (or read them from --input-dir).
2. Rapid transit stops are the stops served by RAPID_ROUTES in stop_times.txt. Each
   platform maps to its parent station; distances use the parent station's coordinates.
3. Each bike station gets the nearest parent station by straight line (haversine)
   distance, ties to the lower stop ID. Beyond --max-distance-m the stop is left empty.
4. Each parent stop gets a name per direction from directions.txt, such as "Alewife"
   for Red direction 1 (table stop_directions). See direction_label for shared stops.
5. All three PostgreSQL tables are replaced together: rows go into staging tables first and
   are swapped in by one transaction. If a download, the parsing, a check or the write
   fails, the existing tables stay exactly as they were.
"""

import argparse
import csv
import io
import json
import logging
import math
import os
import sys
import tempfile
import time
import urllib.error
import urllib.request
import zipfile
from collections import defaultdict
from datetime import datetime, timezone

log = logging.getLogger("station_lookup")

STATION_INFO_URL = os.environ.get(
    "BIKES_STATION_INFO_URL", "https://gbfs.lyft.com/gbfs/1.1/bos/en/station_information.json"
)
STATION_STATUS_URL = os.environ.get(
    "BIKES_STATION_STATUS_URL", "https://gbfs.lyft.com/gbfs/1.1/bos/en/station_status.json"
)
GTFS_URL = os.environ.get("MBTA_GTFS_URL", "https://cdn.mbta.com/MBTA_GTFS.zip")
USER_AGENT = os.environ.get("USER_AGENT", "datafusion-course-project")
STATIC_ROOT = os.environ.get("STATIC_ROOT", "/data/static")

# File names inside a static folder (downloaded or given with --input-dir)
INFO_FILE = "station_information.json"
STATUS_FILE = "station_status.json"
GTFS_FILE = "MBTA_GTFS.zip"

RAPID_ROUTES = {"Red", "Orange", "Blue", "Green-B", "Green-C", "Green-D", "Green-E", "Mattapan"}
DEFAULT_MAX_DISTANCE_M = 800
EARTH_RADIUS_M = 6371008.8

# Sanity floors: a truncated or wrong download fails here instead of replacing good tables.
MIN_STATIONS = 100
MIN_PARENT_STOPS = 50

LOOKUP_TABLE = "station_stop_lookup"
PLATFORMS_TABLE = "stop_platforms"
DIRECTIONS_TABLE = "stop_directions"
COMPASS = {"North", "South", "East", "West"}


class StationLookupError(Exception):
    """Any failure before the swap. The existing tables are not touched."""


# ---------- download ----------

def download(url, dest, user_agent=USER_AGENT, timeout=60, tries=3, backoff=2.0, sleep=time.sleep):
    """GET url into dest. Writes to a temp file first, so a failed download never
    leaves a partial file under the final name."""
    req = urllib.request.Request(url, headers={"User-Agent": user_agent})
    last = None
    for attempt in range(1, tries + 1):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                data = resp.read()
            fd, tmp = tempfile.mkstemp(dir=os.path.dirname(dest), suffix=".part")
            with os.fdopen(fd, "wb") as f:
                f.write(data)
            os.replace(tmp, dest)
            log.info("downloaded %s (%d bytes) -> %s", url, len(data), dest)
            return dest
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            last = e
            log.warning("download failed (attempt %d/%d) %s: %s", attempt, tries, url, e)
            if attempt < tries:
                sleep(backoff ** (attempt - 1))
    raise StationLookupError(f"download failed: {url}: {last}")


def fetch_static(root, day, fetch=download):
    """Download the three inputs into root/<day>/ and return that folder."""
    folder = os.path.join(root, day)
    os.makedirs(folder, exist_ok=True)
    for url, name in ((STATION_INFO_URL, INFO_FILE), (STATION_STATUS_URL, STATUS_FILE), (GTFS_URL, GTFS_FILE)):
        fetch(url, os.path.join(folder, name))
    return folder


# ---------- parsing ----------

def load_stations(info):
    """GBFS station_information -> [{station_id, station_name, lat, lon}]."""
    out = []
    for s in info["data"]["stations"]:
        out.append(
            {
                "station_id": str(s["station_id"]),
                "station_name": s.get("name"),
                "lat": float(s["lat"]),
                "lon": float(s["lon"]),
            }
        )
    return out


def load_status(status):
    """GBFS station_status -> {station_id: (is_installed, is_renting)}."""
    return {
        str(s["station_id"]): (int(s.get("is_installed", 0)), int(s.get("is_renting", 0)))
        for s in status["data"]["stations"]
    }


def _csv(z, name):
    return csv.DictReader(io.TextIOWrapper(z.open(name), "utf-8-sig"))


def load_gtfs(zip_file, rapid_routes=RAPID_ROUTES):
    """MBTA GTFS zip -> (platforms, parents, feed_version).

    platforms: {platform_stop_id: (parent_stop_id, sorted routes)} for every stop a
               rapid transit trip serves. A stop without a parent_station is its own parent.
               Also every other subway or light rail platform (stops.txt vehicle_type equal
               to a rapid route's route_type) under one of those parent stations, with no
               routes: live predictions use some the schedule never does, such as
               terminal tracks (Alewife-01). Commuter rail and bus stops at shared
               stations have other vehicle types and stay out.
    parents:   {parent_stop_id: (stop_name, lat, lon)}
    """
    with zipfile.ZipFile(zip_file) as z:
        route_types = {r["route_id"]: r.get("route_type") for r in _csv(z, "routes.txt")}
        routes = set(route_types)
        rapid_types = {route_types[r] for r in rapid_routes & routes} - {None, ""}
        missing = sorted(rapid_routes - routes)
        if missing:
            log.warning("rapid transit routes not in this GTFS feed: %s", missing)
        trip_route = {r["trip_id"]: r["route_id"] for r in _csv(z, "trips.txt") if r["route_id"] in rapid_routes}
        served = defaultdict(set)
        for r in _csv(z, "stop_times.txt"):
            route = trip_route.get(r["trip_id"])
            if route:
                served[r["stop_id"]].add(route)
        stops = {r["stop_id"]: r for r in _csv(z, "stops.txt")}
        feed_version = None
        if "feed_info.txt" in z.namelist():
            for r in _csv(z, "feed_info.txt"):
                feed_version = r.get("feed_version") or None
                break

    platforms, parents = {}, {}
    for stop_id, rts in served.items():
        stop = stops.get(stop_id)
        if stop is None:
            raise StationLookupError(f"stop_times.txt uses stop {stop_id!r}, which is not in stops.txt")
        parent_id = stop.get("parent_station") or stop_id
        parent = stops.get(parent_id)
        if parent is None:
            raise StationLookupError(f"stop {stop_id!r} has parent {parent_id!r}, which is not in stops.txt")
        platforms[stop_id] = (parent_id, sorted(rts))
        parents[parent_id] = (parent["stop_name"], float(parent["stop_lat"]), float(parent["stop_lon"]))

    for stop_id, stop in stops.items():
        if (
            stop_id not in platforms
            and stop.get("location_type", "") in ("", "0")
            and stop.get("parent_station") in parents
            and stop.get("vehicle_type") in rapid_types
        ):
            platforms[stop_id] = (stop["parent_station"], [])
    return platforms, parents, feed_version


def load_directions(zip_file, rapid_routes=RAPID_ROUTES):
    """directions.txt -> {(route_id, direction_id): (direction, direction_destination)}
    for rapid transit routes, e.g. ("Red", 1): ("North", "Alewife")."""
    with zipfile.ZipFile(zip_file) as z:
        if "directions.txt" not in z.namelist():
            raise StationLookupError("the GTFS feed has no directions.txt")
        return {
            (r["route_id"], int(r["direction_id"])): (r["direction"], r["direction_destination"])
            for r in _csv(z, "directions.txt")
            if r["route_id"] in rapid_routes
        }


def line_of(route):
    """Green-B, Green-C, ... are branches of one Green Line."""
    return "Green" if route.startswith("Green-") else route


def direction_label(routes, direction_id, directions):
    """Name of one direction at a stop served by `routes`.

    One destination per line: "Alewife". A line with two destinations here joins them
    with "or"; with more (Green Line trunk) it becomes "Green Line westbound". Several
    lines at one stop are joined with " · ", e.g. "Ashmont/Braintree · Green Line westbound".
    Returns None when no route has a name for this direction."""
    by_line = defaultdict(list)
    for route in sorted(routes):
        entry = directions.get((route, direction_id))
        if entry:
            by_line[line_of(route)].append(entry)
    parts = []
    for line, entries in sorted(by_line.items()):
        dests = sorted({dest for _, dest in entries})
        if len(dests) <= 2:
            parts.append(" or ".join(dests))
        else:
            way = entries[0][0]
            parts.append(f"{line} Line {way.lower()}{'bound' if way in COMPASS else ''}")
    return " · ".join(parts) or None


def stop_direction_rows(platforms, directions):
    """One row per parent stop and direction that has a name. `shared` is true when
    several routes serve the stop in that direction (the wait is the soonest of them)."""
    routes = defaultdict(set)
    for parent, rts in platforms.values():
        routes[parent].update(rts)
    rows = []
    for parent in sorted(routes):
        for d in (0, 1):
            named = sorted(r for r in routes[parent] if (r, d) in directions)
            label = direction_label(named, d, directions)
            if label:
                rows.append({"stop_id": parent, "direction_id": d, "label": label,
                             "routes": ",".join(named), "shared": len(named) > 1})
    return rows


# ---------- matching ----------

def haversine_m(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return 2 * EARTH_RADIUS_M * math.asin(math.sqrt(a))


def nearest_stop(lat, lon, parents):
    """(distance_m, stop_id) of the nearest parent stop; ties go to the lower stop ID."""
    return min((haversine_m(lat, lon, plat, plon), sid) for sid, (_, plat, plon) in parents.items())


def match_stations(stations, parents, max_distance_m):
    """One lookup row per station. Stop columns are None when the nearest stop is
    farther than max_distance_m. Also returns every station's nearest distance."""
    rows, nearest = [], {}
    for s in stations:
        dist, sid = nearest_stop(s["lat"], s["lon"], parents)
        nearest[s["station_id"]] = dist
        within = dist <= max_distance_m
        rows.append(
            {
                **s,
                "nearest_stop": sid if within else None,
                "stop_name": parents[sid][0] if within else None,
                "stop_distance_m": round(dist, 1) if within else None,
            }
        )
    return rows, nearest


def check_inputs(stations, parents):
    ids = [s["station_id"] for s in stations]
    if len(ids) != len(set(ids)):
        raise StationLookupError("station_information has duplicate station IDs")
    if len(stations) < MIN_STATIONS:
        raise StationLookupError(f"only {len(stations)} bike stations (expected at least {MIN_STATIONS})")
    if len(parents) < MIN_PARENT_STOPS:
        raise StationLookupError(f"only {len(parents)} rapid transit stations (expected at least {MIN_PARENT_STOPS})")


def build(folder, max_distance_m, built_at):
    """Read one static folder and return (lookup_rows, platform_rows, direction_rows, summary).
    Touches no database."""
    try:
        with open(os.path.join(folder, INFO_FILE), encoding="utf-8") as f:
            stations = load_stations(json.load(f))
        with open(os.path.join(folder, STATUS_FILE), encoding="utf-8") as f:
            status = load_status(json.load(f))
        platforms, parents, feed_version = load_gtfs(os.path.join(folder, GTFS_FILE))
        directions = load_directions(os.path.join(folder, GTFS_FILE))
    except StationLookupError:
        raise
    except (OSError, ValueError, KeyError, TypeError, zipfile.BadZipFile) as e:
        raise StationLookupError(f"could not read inputs in {folder}: {e!r}") from e
    check_inputs(stations, parents)

    rows, nearest = match_stations(stations, parents, max_distance_m)
    for r in rows:
        r.update(max_distance_m=max_distance_m, gtfs_feed_version=feed_version, built_at=built_at)
    platform_rows = [
        {"platform_stop_id": pid, "parent_stop_id": parent, "routes": ",".join(rts) or None}
        for pid, (parent, rts) in sorted(platforms.items())
    ]

    direction_rows = stop_direction_rows(platforms, directions)

    installed = [sid for sid, (inst, _) in status.items() if inst == 1 and sid in nearest]
    summary = {
        "stations": len(rows),
        "matched": sum(r["nearest_stop"] is not None for r in rows),
        "installed": len(installed),
        "installed_within": {
            d: sum(nearest[s] <= d for s in installed) for d in sorted({300, 500, 800, 1000, max_distance_m})
        },
        "platforms": len(platform_rows),
        "parent_stops": len(parents),
        "stop_directions": len(direction_rows),
        "gtfs_feed_version": feed_version,
    }
    return rows, platform_rows, direction_rows, summary


# ---------- PostgreSQL ----------

def lookup_ddl(table):
    return f"""CREATE TABLE {table} (
    station_id        text PRIMARY KEY,
    station_name      text,
    lat               double precision NOT NULL,
    lon               double precision NOT NULL,
    nearest_stop      text,
    stop_name         text,
    stop_distance_m   double precision,
    max_distance_m    integer NOT NULL,
    gtfs_feed_version text,
    built_at          timestamptz NOT NULL
)"""


def platforms_ddl(table):
    return f"""CREATE TABLE {table} (
    platform_stop_id text PRIMARY KEY,
    parent_stop_id   text NOT NULL,
    routes           text
)"""


def directions_ddl(table):
    return f"""CREATE TABLE {table} (
    stop_id      text NOT NULL,
    direction_id integer NOT NULL,
    label        text NOT NULL,
    routes       text NOT NULL,
    shared       boolean NOT NULL,
    PRIMARY KEY (stop_id, direction_id)
)"""


class LookupStore:
    """Replaces the lookup, platform and direction tables together, or not at all."""

    def __init__(self, spark, url, user, password, lookup_table=LOOKUP_TABLE, platforms_table=PLATFORMS_TABLE,
                 directions_table=DIRECTIONS_TABLE):
        self.spark = spark
        self.url, self.user, self.password = url, user, password
        self.tables = {lookup_table: lookup_ddl, platforms_table: platforms_ddl, directions_table: directions_ddl}
        self.lookup_table, self.platforms_table = lookup_table, platforms_table
        self.directions_table = directions_table

    @staticmethod
    def staging(table):
        return f"{table}_staging"

    def connect(self):
        # The driver jar is on Spark's classloader, which DriverManager can't see.
        props = self.spark._jvm.java.util.Properties()
        props.setProperty("user", self.user)
        props.setProperty("password", self.password)
        return self.spark._jvm.org.postgresql.Driver().connect(self.url, props)

    def _execute(self, conn, statements):
        stmt = conn.createStatement()
        try:
            for sql in statements:
                stmt.execute(sql)
        finally:
            stmt.close()

    def _count(self, conn, table):
        stmt = conn.createStatement()
        try:
            rs = stmt.executeQuery(f"SELECT count(*) FROM {table}")
            rs.next()
            return rs.getLong(1)
        finally:
            stmt.close()

    def _write(self, table, rows, schema):
        (
            self.spark.createDataFrame(rows, schema)
            .write.format("jdbc")
            .option("driver", "org.postgresql.Driver")
            .option("url", self.url)
            .option("dbtable", table)
            .option("user", self.user)
            .option("password", self.password)
            .mode("append")  # into the staging table created above with explicit types
            .save()
        )

    def swap_statements(self):
        out = []
        for table in self.tables:
            stg = self.staging(table)
            out += [
                f"DROP TABLE IF EXISTS {table}",
                f"ALTER TABLE {stg} RENAME TO {table}",
                f"ALTER INDEX {stg}_pkey RENAME TO {table}_pkey",
            ]
        return out

    def replace(self, lookup_rows, platform_rows, direction_rows):
        from pyspark.sql.types import (BooleanType, DoubleType, IntegerType, StringType, StructField,
                                       StructType, TimestampType)

        lookup_schema = StructType(
            [
                StructField("station_id", StringType(), False),
                StructField("station_name", StringType(), True),
                StructField("lat", DoubleType(), False),
                StructField("lon", DoubleType(), False),
                StructField("nearest_stop", StringType(), True),
                StructField("stop_name", StringType(), True),
                StructField("stop_distance_m", DoubleType(), True),
                StructField("max_distance_m", IntegerType(), False),
                StructField("gtfs_feed_version", StringType(), True),
                StructField("built_at", TimestampType(), False),
            ]
        )
        platform_schema = StructType(
            [
                StructField("platform_stop_id", StringType(), False),
                StructField("parent_stop_id", StringType(), False),
                StructField("routes", StringType(), True),
            ]
        )
        direction_schema = StructType(
            [
                StructField("stop_id", StringType(), False),
                StructField("direction_id", IntegerType(), False),
                StructField("label", StringType(), False),
                StructField("routes", StringType(), False),
                StructField("shared", BooleanType(), False),
            ]
        )
        expected = {self.lookup_table: len(lookup_rows), self.platforms_table: len(platform_rows),
                    self.directions_table: len(direction_rows)}

        conn = self.connect()
        try:
            # 1. fresh staging tables with explicit column types
            self._execute(
                conn,
                [s for t, ddl in self.tables.items() for s in (f"DROP TABLE IF EXISTS {self.staging(t)}", ddl(self.staging(t)))],
            )
            # 2. load them; the live tables are not touched
            self._write(self.staging(self.lookup_table), lookup_rows, lookup_schema)
            self._write(self.staging(self.platforms_table), platform_rows, platform_schema)
            self._write(self.staging(self.directions_table), direction_rows, direction_schema)
            # 3. check and swap in one transaction
            conn.setAutoCommit(False)
            try:
                for table, n in expected.items():
                    got = self._count(conn, self.staging(table))
                    if got != n:
                        raise StationLookupError(f"{self.staging(table)} has {got} rows, expected {n}")
                self._execute(conn, self.swap_statements())
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.setAutoCommit(True)
        finally:
            try:  # leftover staging tables after a failure
                self._execute(conn, [f"DROP TABLE IF EXISTS {self.staging(t)}" for t in self.tables])
            except Exception as e:  # noqa: BLE001
                log.warning("could not drop staging tables: %s", e)
            conn.close()


# ---------- entry point ----------

def spark_session():
    from pyspark.sql import SparkSession

    jar = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "dependencies", "jars",
                       "postgresql-42.7.7.jar")
    return (
        SparkSession.builder.appName("StationLookup")
        .config("spark.jars", jar)
        .config("spark.sql.ansi.enabled", False)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", 4)
        .config("spark.ui.enabled", False)
        .getOrCreate()
    )


def run(max_distance_m, input_dir=None, static_root=STATIC_ROOT, store_factory=None, fetch=download, now=None):
    """Download (unless input_dir), build, then replace the tables. Any failure before
    or during the replace leaves the existing tables as they were."""
    now = now or datetime.now(timezone.utc)
    folder = input_dir or fetch_static(static_root, now.strftime("%Y-%m-%d"), fetch=fetch)
    lookup_rows, platform_rows, direction_rows, summary = build(folder, max_distance_m, now)
    store = store_factory()
    store.replace(lookup_rows, platform_rows, direction_rows)
    return summary


def main(argv=None):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--max-distance-m", type=int, default=DEFAULT_MAX_DISTANCE_M)
    ap.add_argument("--input-dir", help="read the three input files from this folder instead of downloading")
    args = ap.parse_args(argv)
    if args.max_distance_m <= 0:
        ap.error("--max-distance-m must be positive")

    url = f"jdbc:postgresql://rk-postgres:5432/{os.environ['POSTGRES_DB']}"
    spark = None

    def store_factory():
        nonlocal spark
        spark = spark_session()
        return LookupStore(spark, url, os.environ["POSTGRES_USER"], os.environ["POSTGRES_PASSWORD"])

    try:
        summary = run(args.max_distance_m, input_dir=args.input_dir, store_factory=store_factory)
    except Exception as e:  # noqa: BLE001
        log.error("station lookup failed, existing tables left unchanged: %s", e)
        return 1
    finally:
        if spark is not None:
            spark.stop()
    log.info("station lookup replaced %s, %s and %s: %s", LOOKUP_TABLE, PLATFORMS_TABLE, DIRECTIONS_TABLE,
             json.dumps(summary))
    return 0


if __name__ == "__main__":
    sys.exit(main())
