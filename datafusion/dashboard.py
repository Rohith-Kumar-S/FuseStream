"""Step 6: data and display rules for the station dashboard page.

The page shows the latest bike snapshot of station_conditions (live) or
station_conditions_replay (replay). Everything here except the two database
helpers is plain Python, so it is unit tested without Streamlit.
"""

import json
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

LIVE_TABLE = "station_conditions"
REPLAY_TABLE = "station_conditions_replay"
LOCAL_TZ = ZoneInfo("America/New_York")
RECENT_REPLAY = timedelta(hours=2)   # same rule as the execute page's replay wait
STALE_LIVE_S = 300                   # live snapshot older than this gets a warning

DEFAULT_LOW_BIKES = 2      # bikes_available at or below this is low
DEFAULT_LONG_WAIT = 10.0   # minutes; a wait at or above this in either direction is long

# category -> (label, map RGB, table row tint)
CATEGORIES = {
    "both": ("Low on bikes and long train wait", (123, 44, 191), "#e6d4fa"),
    "low": ("Low on bikes", (214, 40, 40), "#fbd3d3"),
    "wait": ("Long train wait", (230, 150, 30), "#fde6c2"),
    "ok": ("Neither", (120, 130, 145), None),
}
SHARED_MARK = " †"
MAP_ORDER = {"ok": 0, "wait": 1, "low": 2, "both": 3}   # later is drawn on top
MAP_RADIUS_M = {"both": 140}                            # stations with both problems drawn larger
DEFAULT_RADIUS_M = 70
PRECIPITATION_TEXT = {"none": "no rain or snow"}


# ---------- mode and banner ----------

def parse_utc(text):
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def default_mode(run, now):
    """Replay when the latest replay run is running or started in the last 2 hours."""
    if run and (run.get("status") == "running" or now - parse_utc(run["started_at"]) <= RECENT_REPLAY):
        return "Replay"
    return "Live"


def speed_text(speed):
    if speed in (None, "", "max"):
        return "max speed"
    value = float(speed)
    return f"{value:g}x"


def local(t, fmt):
    return t.astimezone(LOCAL_TZ).strftime(fmt)


def banner(mode, snapshot_time, run, now):
    """(level, text) for the top banner. level is info, success or warning."""
    if mode == "Replay":
        if snapshot_time is None:
            return "info", "REPLAY · no replayed rows yet"
        parts = ["REPLAY", f"replayed time {local(snapshot_time, '%b %d %H:%M:%S')} Boston time"]
        if run:
            parts += [speed_text(run.get("speed")),
                      f"window {run.get('start_local')}–{run.get('end_local')} on {run.get('date')}",
                      run.get("status", "")]
        return "info", " · ".join(p for p in parts if p)
    if snapshot_time is None:
        return "warning", "LIVE · no rows in station_conditions yet. Execute a pipeline in Live mode."
    age = int((now - snapshot_time).total_seconds())
    text = f"LIVE · snapshot {local(snapshot_time, '%H:%M:%S')} Boston time · {age_text(age)} ago"
    if age > STALE_LIVE_S:
        return "warning", text + " · no newer snapshot, is the live pipeline running?"
    return "success", text


def age_text(seconds):
    seconds = max(seconds, 0)
    if seconds < 120:
        return f"{seconds} s"
    if seconds < 7200:
        return f"{seconds // 60} min"
    return f"{seconds // 3600} h"


# ---------- rows ----------

def wait_cell(label, minutes, shared):
    """'Alewife in 4.2 min', with † at stops shared by several lines."""
    mark = SHARED_MARK if shared else ""
    if minutes is None:
        return f"{label}: no prediction{mark}" if label else ""
    return f"{label + ' in' if label else 'Next train in'} {minutes:.1f} min{mark}"


def is_long(minutes, long_wait):
    return minutes is not None and minutes >= long_wait


def category(row, low_bikes, long_wait):
    low = row.get("bikes_available") is not None and row["bikes_available"] <= low_bikes
    wait = is_long(row.get("next_train_min_0"), long_wait) or is_long(row.get("next_train_min_1"), long_wait)
    return "both" if low and wait else "low" if low else "wait" if wait else "ok"


def sort_rows(rows):
    """Fewest bikes first; among equals, most free docks first, then by name."""
    return sorted(rows, key=lambda r: (r.get("bikes_available") is None, r.get("bikes_available") or 0,
                                       -(r.get("docks_available") or 0), r.get("station_name") or ""))


def plural(n, word):
    return f"{n} {word}" if n == 1 else f"{n} {word}s"


def summary_line(categories):
    """'14 stations low on bikes, 3 of them also with a long train wait.'"""
    low = sum(c in ("low", "both") for c in categories)
    both = sum(c == "both" for c in categories)
    wait_only = sum(c == "wait" for c in categories)
    text = f"{plural(low, 'station')} low on bikes, {both} of them also with a long train wait."
    if wait_only:
        text += f" {plural(wait_only, 'other station')} with a long train wait only."
    return text


def view_rows(rows, low_bikes, long_wait):
    """Rows for the table and map, each with its category and display text. Stations
    low on bikes with a long train wait come first, then the rest by fewest bikes."""
    out = []
    for r in sort_rows(rows):
        cat = category(r, low_bikes, long_wait)
        out.append({
            **r,
            "category": cat,
            "flag": "" if cat == "ok" else CATEGORIES[cat][0],
            "stop": r.get("stop_name") or r.get("nearest_stop") or "",
            "wait_a": wait_cell(r.get("label_0"), r.get("next_train_min_0"), r.get("shared_0")),
            "wait_b": wait_cell(r.get("label_1"), r.get("next_train_min_1"), r.get("shared_1")),
            "color": [*CATEGORIES[cat][1], 220 if cat != "ok" else 150],
        })
    return sorted(out, key=lambda r: r["category"] != "both")   # stable: keeps the bike order


def map_points(view):
    """Map points with a radius, ordered so highlighted stations are drawn on top and
    stations with both problems last of all."""
    return [{**r, "radius": MAP_RADIUS_M.get(r["category"], DEFAULT_RADIUS_M)}
            for r in sorted(view, key=lambda r: MAP_ORDER[r["category"]])]


def weather_text(view):
    """'-2.8 °C, no rain or snow' from the first row with a weather value."""
    w = next((r for r in view if r.get("temp_c") is not None or r.get("precipitation")), {})
    temp = "–" if w.get("temp_c") is None else f"{w['temp_c']:g}"
    precip = w.get("precipitation")
    return f"{temp} °C, {PRECIPITATION_TEXT.get(precip, precip) or 'no precipitation reading'}"


# ---------- database ----------

def snapshot_sql(table, stop_only):
    """One JSON document: the latest event_time and its rows with stop and direction names."""
    if table not in (LIVE_TABLE, REPLAY_TABLE):
        raise ValueError(f"unknown table {table!r}")
    where = "WHERE c.nearest_stop IS NOT NULL" if stop_only else ""
    return f"""
WITH latest AS (SELECT max(event_time) AS t FROM {table})
SELECT json_build_object(
  'event_time', (SELECT to_char(t AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') FROM latest),
  'rows', coalesce((SELECT json_agg(r) FROM (
    SELECT c.station_id, c.station_name, c.lat, c.lon, c.bikes_available, c.docks_available,
           c.nearest_stop, s.stop_name, c.stop_distance_m, c.next_train_min_0, c.next_train_min_1,
           c.temp_c, c.precipitation,
           d0.label AS label_0, d0.shared AS shared_0, d1.label AS label_1, d1.shared AS shared_1
    FROM {table} c
    JOIN latest ON c.event_time = latest.t
    LEFT JOIN (SELECT DISTINCT nearest_stop, stop_name FROM station_stop_lookup) s
           ON s.nearest_stop = c.nearest_stop
    LEFT JOIN stop_directions d0 ON d0.stop_id = c.nearest_stop AND d0.direction_id = 0
    LEFT JOIN stop_directions d1 ON d1.stop_id = c.nearest_stop AND d1.direction_id = 1
    {where}) r), '[]'::json))"""


def jdbc_strings(spark, url, user, password, statements):
    """Run each query on the project PostgreSQL through the JDBC driver Spark already
    loaded, and return the first column of the first row of each."""
    props = spark._jvm.java.util.Properties()
    props.setProperty("user", user)
    props.setProperty("password", password)
    conn = spark._jvm.org.postgresql.Driver().connect(url, props)
    try:
        out = []
        for sql in statements:
            stmt = conn.createStatement()
            try:
                rs = stmt.executeQuery(sql)
                out.append(rs.getString(1) if rs.next() else None)
            finally:
                stmt.close()
        return out
    finally:
        conn.close()


def fetch_snapshot(spark, jdbc, table, stop_only):
    """(snapshot_time or None, rows). A table that doesn't exist yet gives (None, [])."""
    url, user, password = jdbc
    exists, = jdbc_strings(spark, url, user, password, [f"SELECT to_regclass('{table}') IS NOT NULL"])
    if exists != "t":
        return None, []
    doc, = jdbc_strings(spark, url, user, password, [snapshot_sql(table, stop_only)])
    data = json.loads(doc)
    t = parse_utc(data["event_time"]) if data["event_time"] else None
    return t, data["rows"]


def latest_replay_run(db):
    return db["replay_runs"].find_one({}, {"_id": 0}, sort=[("started_at", -1)])
