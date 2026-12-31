"""Part 5b: unit tests for the time window join step function (window_join.py).

Small hand made data. Times are naive UTC datetimes (the session and the
container run in UTC).
"""

from datetime import datetime, timedelta

import pytest
from pyspark.sql import types as T

from window_join import Batch, JoinState, WindowJoinConfig, run_batches, step
from window_join_reference import reference_table

BIKE_SCHEMA = T.StructType([
    T.StructField("event_time", T.TimestampType()), T.StructField("station_id", T.StringType()),
    T.StructField("station_name", T.StringType()), T.StructField("lat", T.DoubleType()),
    T.StructField("lon", T.DoubleType()), T.StructField("bikes_available", T.IntegerType()),
    T.StructField("docks_available", T.IntegerType()), T.StructField("nearest_stop", T.StringType()),
    T.StructField("stop_distance_m", T.DoubleType())])
TRAIN_SCHEMA = T.StructType([
    T.StructField("event_time", T.TimestampType()), T.StructField("trip_id", T.StringType()),
    T.StructField("snapshot_size", T.IntegerType()),
    T.StructField("trip_schedule_relationship", T.StringType()),
    T.StructField("stop_id", T.StringType()), T.StructField("parent_stop_id", T.StringType()),
    T.StructField("direction_id", T.IntegerType()), T.StructField("arrival_time", T.TimestampType()),
    T.StructField("departure_time", T.TimestampType()),
    T.StructField("stop_schedule_relationship", T.StringType())])
WEATHER_SCHEMA = T.StructType([
    T.StructField("event_time", T.TimestampType()), T.StructField("temp_c", T.DoubleType()),
    T.StructField("precipitation", T.StringType())])

DAY = datetime(2027, 1, 5)


def at(hms):
    h, m, s = (int(x) for x in hms.split(":"))
    return DAY.replace(hour=h, minute=m, second=s)


def bike(t, sid="s-kendall", stop="place-knncl", bikes=2, name=None):
    return {"event_time": at(t) if isinstance(t, str) else t, "station_id": sid,
            "station_name": name or sid, "lat": 42.36, "lon": -71.08, "bikes_available": bikes,
            "docks_available": 17, "nearest_stop": stop,
            "stop_distance_m": 100.6 if stop else None}


def train(t, trip, size, stop="place-knncl", direction=0, arrival=None, departure=None,
          trip_status="SCHEDULED", stop_status="SCHEDULED", platform=None):
    tt = at(t) if isinstance(t, str) else t
    conv = lambda x: at(x) if isinstance(x, str) else x
    return {"event_time": tt, "trip_id": trip, "snapshot_size": size,
            "trip_schedule_relationship": trip_status,
            "stop_id": (platform or (f"{stop}-p{direction}" if stop else None)),
            "parent_stop_id": stop, "direction_id": direction if stop else None,
            "arrival_time": conv(arrival), "departure_time": conv(departure),
            "stop_schedule_relationship": stop_status if stop else None}


def no_stop_trip(t, trip, size, status="SCHEDULED"):
    """A trip with an empty stop list, as Explode with empty lists kept gives it."""
    return train(t, trip, size, stop=None, trip_status=status)


def wx(t, temp, precip):
    return {"event_time": at(t) if isinstance(t, str) else t, "temp_c": temp, "precipitation": precip}


def fillers(t, size, have, prefix):
    """Trips with no stops so a snapshot reaches `have` distinct trips out of `size`."""
    return [no_stop_trip(t, f"{prefix}{i}", size) for i in range(have)]


def mk(spark, bikes=None, trains=None, weather=None):
    return Batch(
        bikes=spark.createDataFrame(bikes, BIKE_SCHEMA) if bikes else None,
        trains=spark.createDataFrame(trains, TRAIN_SCHEMA) if trains else None,
        weather=spark.createDataFrame(weather, WEATHER_SCHEMA) if weather else None,
    )


def rows_of(result):
    return {} if result.rows is None else {
        (r["station_id"], r["event_time"]): r.asDict() for r in result.rows.collect()}


CFG = WindowJoinConfig()


# ---------- the worked example from the Step 5 proposal ----------

def worked_example_records():
    bikes = [bike("13:15:00", "s-kendall", "place-knncl", name="Kendall T"),
             bike("13:15:00", "s-salem", None, bikes=5, name="Salem Depot")]
    trains = (
        # 13:13:30: full, 180 of 180 (5 trips at Kendall + 175 others)
        [train("13:13:30", "T1", 180, direction=0, arrival="13:14:40"),        # before the bike time
         train("13:13:30", "T2", 180, direction=0, arrival="13:18:00"),        # -> 3.0
         train("13:13:30", "T3", 180, direction=0, arrival="13:16:00", trip_status="CANCELED"),
         train("13:13:30", "T4", 180, direction=1, arrival="13:15:45", stop_status="SKIPPED"),
         train("13:13:30", "T5", 180, direction=1, departure="13:21:30", trip_status="ADDED")]  # -> 6.5
        + fillers("13:13:30", 180, 175, "A")
        # 13:14:30: incomplete, 170 of 180. Would give 0.3 if used.
        + [train("13:14:30", "T2", 180, direction=0, arrival="13:15:20")]
        + fillers("13:14:30", 180, 169, "B")
        # 13:15:30: full and newer than the bike, so it releases the join. Not used.
        + [train("13:15:30", "T2", 181, direction=0, arrival="13:15:50")]
        + fillers("13:15:30", 181, 180, "C")
    )
    weather = [wx("10:50:00", -5.0, "none"),     # more than 2 h old
               wx("12:54:00", 1.7, "snow"),      # used
               wx("13:54:00", 9.0, "rain")]      # after the bike snapshot
    return bikes, trains, weather


def test_worked_example(spark):
    bikes, trains, weather = worked_example_records()
    res = step(spark, JoinState(), mk(spark, bikes, trains, weather), CFG)
    out = rows_of(res)
    k = out[("s-kendall", at("13:15:00"))]
    assert (k["nearest_stop"], k["stop_distance_m"]) == ("place-knncl", 100.6)
    assert k["next_train_min_0"] == 3.0
    assert k["next_train_min_1"] == 6.5
    assert (k["temp_c"], k["precipitation"]) == (1.7, "snow")
    s = out[("s-salem", at("13:15:00"))]
    assert s["nearest_stop"] is None and s["next_train_min_0"] is None and s["next_train_min_1"] is None
    assert (s["temp_c"], s["precipitation"]) == (1.7, "snow")
    assert len(out) == 2
    assert out == reference_table(bikes, trains, weather)


# ---------- matching ----------

def full_snapshot(t, preds, size=None, prefix="F"):
    """A full snapshot made of `preds` plus trips with no stops."""
    size = size or len(preds) + 2
    return [train(t, *p[:1], size, **p[1]) for p in preds] + fillers(t, size, size - len(preds), prefix + t)


def test_waits_round_to_tenth_and_departure_fallback(spark):
    trains = full_snapshot("08:00:00", [
        ("a", {"direction": 0, "arrival": "08:01:40"}),            # 100 s -> 1.7
        ("b", {"direction": 1, "departure": "08:02:09"}),          # no arrival: departure, 129 s -> 2.2 (2.15 half up)
    ]) + full_snapshot("08:01:30", [], prefix="N")
    out = rows_of(step(spark, JoinState(), mk(spark, [bike("08:00:00")], trains), CFG))
    r = out[("s-kendall", at("08:00:00"))]
    assert (r["next_train_min_0"], r["next_train_min_1"]) == (1.7, 2.2)


def test_shared_stop_uses_soonest_train_and_end_of_line_is_empty(spark):
    trains = full_snapshot("08:00:00", [
        ("red-1", {"direction": 0, "arrival": "08:06:00", "platform": "70061"}),
        ("green-1", {"direction": 0, "arrival": "08:03:00", "platform": "70201"}),   # other line, same parent
        ("other-stop", {"direction": 1, "arrival": "08:01:00", "stop": "place-elsewhere"}),
    ]) + full_snapshot("08:01:30", [], prefix="N")
    out = rows_of(step(spark, JoinState(), mk(spark, [bike("08:00:00")], trains), CFG))
    r = out[("s-kendall", at("08:00:00"))]
    assert r["next_train_min_0"] == 3.0
    assert r["next_train_min_1"] is None   # no prediction in direction 1 at this stop


def test_only_predictions_after_the_bike_time(spark):
    trains = full_snapshot("08:00:00", [
        ("a", {"direction": 0, "arrival": "07:59:00"}),
        ("b", {"direction": 0, "arrival": "08:00:00"}),   # exactly at the bike time: not after
    ]) + full_snapshot("08:01:30", [], prefix="N")
    out = rows_of(step(spark, JoinState(), mk(spark, [bike("08:00:00")], trains), CFG))
    assert out[("s-kendall", at("08:00:00"))]["next_train_min_0"] is None


# ---------- missing, old and future records ----------

def test_snapshot_older_than_five_minutes_is_not_used(spark):
    trains = full_snapshot("07:54:59", [("a", {"direction": 0, "arrival": "08:03:00"})]) \
        + full_snapshot("08:01:00", [], prefix="N")
    out = rows_of(step(spark, JoinState(), mk(spark, [bike("08:00:00")], trains), CFG))
    assert out[("s-kendall", at("08:00:00"))]["next_train_min_0"] is None


def test_snapshot_exactly_five_minutes_old_is_used(spark):
    trains = full_snapshot("07:55:00", [("a", {"direction": 0, "arrival": "08:03:00"})]) \
        + full_snapshot("08:01:00", [], prefix="N")
    out = rows_of(step(spark, JoinState(), mk(spark, [bike("08:00:00")], trains), CFG))
    assert out[("s-kendall", at("08:00:00"))]["next_train_min_0"] == 3.0


def test_only_incomplete_snapshot_gives_empty_waits(spark):
    trains = [train("07:59:00", "a", 5, direction=0, arrival="08:03:00")] + fillers("07:59:00", 5, 3, "X") \
        + full_snapshot("08:01:00", [], prefix="N")
    out = rows_of(step(spark, JoinState(), mk(spark, [bike("08:00:00")], trains), CFG))
    assert out[("s-kendall", at("08:00:00"))]["next_train_min_0"] is None


def test_weather_window(spark):
    trains = full_snapshot("08:01:00", [], prefix="N")
    cases = {
        "exactly 2 h before": ([wx("06:00:00", 1.0, "none")], 1.0),
        "older than 2 h": ([wx("05:59:59", 1.0, "none")], None),
        "only after the bike": ([wx("08:00:01", 1.0, "none")], None),
        "latest of several": ([wx("07:00:00", 1.0, "none"), wx("07:30:00", 2.0, "rain"),
                               wx("08:00:00", 3.0, "snow")], 3.0),
        "none at all": ([], None),
    }
    for name, (weather, temp) in cases.items():
        out = rows_of(step(spark, JoinState(), mk(spark, [bike("08:00:00")], trains, weather), CFG))
        assert out[("s-kendall", at("08:00:00"))]["temp_c"] == temp, name


def test_weather_columns_use_the_latest_observation_with_a_value(spark):
    """temp_c and precipitation are chosen separately: an observation without a
    temperature doesn't hide the previous temperature."""
    trains = full_snapshot("08:01:00", [], prefix="N")
    weather = [wx("07:00:00", 2.0, "rain"),
               wx("07:54:00", None, "none"),     # newest, but no temperature
               wx("06:30:00", 9.0, None)]
    out = rows_of(step(spark, JoinState(), mk(spark, [bike("08:00:00")], trains, weather), CFG))
    r = out[("s-kendall", at("08:00:00"))]
    assert (r["temp_c"], r["precipitation"]) == (2.0, "none")
    assert out == reference_table([bike("08:00:00")], trains, weather)
    # neither column has a value within 2 hours
    weather = [wx("07:54:00", None, None), wx("05:00:00", 1.0, "snow")]
    out = rows_of(step(spark, JoinState(), mk(spark, [bike("08:00:00")], trains, weather), CFG))
    r = out[("s-kendall", at("08:00:00"))]
    assert (r["temp_c"], r["precipitation"]) == (None, None)


def test_late_observation_with_only_a_temperature_revises_only_temp(spark):
    trains = full_snapshot("07:59:30", []) + full_snapshot("08:00:30", [], prefix="N")
    r1 = step(spark, JoinState(), mk(spark, [bike("08:00:00")], trains, [wx("07:00:00", 1.0, "rain")]), CFG)
    r2 = step(spark, r1.state, mk(spark, weather=[wx("07:54:00", 3.0, None)]), CFG)
    row = rows_of(r2)[("s-kendall", at("08:00:00"))]
    assert (row["temp_c"], row["precipitation"]) == (3.0, "rain")


# ---------- waiting, timeout and revisions ----------

def test_bike_waits_for_a_newer_mbta_snapshot(spark):
    snap = full_snapshot("07:59:30", [("a", {"direction": 0, "arrival": "08:03:00"})])
    r1 = step(spark, JoinState(), mk(spark, [bike("08:00:00")], snap), CFG)
    assert r1.rows is None and r1.stats["pending_rows"] == 1
    r2 = step(spark, r1.state, mk(spark, trains=full_snapshot("08:00:30", [], prefix="N")), CFG)
    assert rows_of(r2)[("s-kendall", at("08:00:00"))]["next_train_min_0"] == 3.0


def test_timeout_writes_empty_waits_then_revises(spark):
    snap = full_snapshot("07:59:30", [("a", {"direction": 0, "arrival": "08:03:00"})])
    r1 = step(spark, JoinState(), mk(spark, [bike("08:00:00")], snap), CFG)
    # bike time moves 4:59 ahead: still waiting
    r2 = step(spark, r1.state, mk(spark, [bike("08:04:59")]), CFG)
    assert r2.rows is None
    # 5:00 ahead with no newer MBTA: written with empty waits
    r3 = step(spark, r2.state, mk(spark, [bike("08:05:00")]), CFG)
    out = rows_of(r3)
    assert list(out) == [("s-kendall", at("08:00:00"))]
    assert out[("s-kendall", at("08:00:00"))]["next_train_min_0"] is None
    # newer MBTA arrives: the 08:00 row is revised, the 08:04:59 one written
    r4 = step(spark, r3.state, mk(spark, trains=full_snapshot("08:05:30", [], prefix="N")), CFG)
    out = rows_of(r4)
    assert out[("s-kendall", at("08:00:00"))]["next_train_min_0"] == 3.0
    assert ("s-kendall", at("08:04:59")) in out


def test_late_weather_revises_the_row(spark):
    trains = full_snapshot("07:59:30", []) + full_snapshot("08:00:30", [], prefix="N")
    r1 = step(spark, JoinState(), mk(spark, [bike("08:00:00")], trains, [wx("07:00:00", 1.0, "none")]), CFG)
    assert rows_of(r1)[("s-kendall", at("08:00:00"))]["temp_c"] == 1.0
    r2 = step(spark, r1.state, mk(spark, weather=[wx("07:54:00", 2.0, "rain")]), CFG)
    row = rows_of(r2)[("s-kendall", at("08:00:00"))]
    assert (row["temp_c"], row["precipitation"]) == (2.0, "rain")


def test_only_changed_rows_are_returned(spark):
    trains = full_snapshot("07:59:30", []) + full_snapshot("08:00:30", [], prefix="N")
    r1 = step(spark, JoinState(), mk(spark, [bike("08:00:00")], trains, [wx("07:00:00", 1.0, "none")]), CFG)
    # an older observation can't change the row; a duplicate MBTA trip neither
    r2 = step(spark, r1.state, mk(spark, trains=full_snapshot("08:00:30", [], prefix="N")[:1],
                                  weather=[wx("06:30:00", 5.0, "snow")]), CFG)
    assert r2.rows is None
    assert r2.stats["recomputed_times"] == 1   # it was looked at, but nothing changed


def test_unaffected_snapshots_are_not_recomputed(spark):
    trains = full_snapshot("07:59:30", []) + full_snapshot("08:00:30", [], prefix="N")
    r1 = step(spark, JoinState(), mk(spark, [bike("08:00:00")], trains), CFG)
    # weather from after the bike time can't change it
    r2 = step(spark, r1.state, mk(spark, weather=[wx("08:10:00", 5.0, "snow")]), CFG)
    assert r2.stats["recomputed_times"] == 0 and r2.rows is None


# ---------- snapshot counting ----------

def test_duplicate_messages_do_not_change_snapshot_counts(spark):
    """A poller restart may resend its last snapshot. Size 3, but only 2 distinct
    trips (one sent three times): it must stay incomplete."""
    dup = train("07:59:30", "a", 3, direction=0, arrival="08:03:00")
    trains = [dup, dup, dup, no_stop_trip("07:59:30", "b", 3)] + full_snapshot("08:00:30", [], prefix="N")
    res = step(spark, JoinState(), mk(spark, [bike("08:00:00")], trains), CFG)
    snaps = {r["snapshot_time"]: r for r in res.state.snapshots.collect()}
    assert (snaps[at("07:59:30")]["trips_seen"], snaps[at("07:59:30")]["is_full"]) == (2, False)
    assert rows_of(res)[("s-kendall", at("08:00:00"))]["next_train_min_0"] is None
    # the same duplicates again in a later batch still count once
    res2 = step(spark, res.state, mk(spark, trains=[dup, dup]), CFG)
    snaps = {r["snapshot_time"]: r for r in res2.state.snapshots.collect()}
    assert snaps[at("07:59:30")]["trips_seen"] == 2


def test_trips_without_stops_count_toward_the_snapshot(spark):
    trains = [train("07:59:30", "a", 3, direction=0, arrival="08:03:00"),
              no_stop_trip("07:59:30", "b", 3),
              no_stop_trip("07:59:30", "c", 3, status="CANCELED")] + full_snapshot("08:00:30", [], prefix="N")
    res = step(spark, JoinState(), mk(spark, [bike("08:00:00")], trains), CFG)
    assert rows_of(res)[("s-kendall", at("08:00:00"))]["next_train_min_0"] == 3.0
    trips = {r["trip_id"] for r in res.state.trips.filter("snapshot_time = '2027-01-05 07:59:30'").collect()}
    preds = {r["trip_id"] for r in res.state.predictions.filter("snapshot_time = '2027-01-05 07:59:30'").collect()}
    assert trips == {"a", "b", "c"} and preds == {"a"}


def test_snapshot_split_across_batches_becomes_full_and_revises(spark):
    part1 = [train("07:59:30", "a", 3, direction=0, arrival="08:03:00"), no_stop_trip("07:59:30", "b", 3)]
    part2 = [no_stop_trip("07:59:30", "c", 3)]
    r1 = step(spark, JoinState(), mk(spark, [bike("08:00:00")], part1), CFG)
    r2 = step(spark, r1.state, mk(spark, trains=part2), CFG)       # snapshot now full, bike still waiting
    assert r2.rows is None
    r3 = step(spark, r2.state, mk(spark, trains=full_snapshot("08:00:30", [], prefix="N")), CFG)
    assert rows_of(r3)[("s-kendall", at("08:00:00"))]["next_train_min_0"] == 3.0


# ---------- settling and late bike rows ----------

def test_settled_snapshot_drops_late_bike_rows(spark):
    trains = full_snapshot("07:59:30", []) + full_snapshot("08:01:30", [], prefix="N")
    weather = [wx("07:50:00", 1.0, "none"), wx("08:01:00", 1.0, "none")]
    r1 = step(spark, JoinState(), mk(spark, [bike("08:00:00"), bike("08:01:00", "s-other")], trains, weather), CFG)
    assert r1.stats["settled_through"] is not None   # 08:00 settled: MBTA, weather and bikes newer
    late = step(spark, r1.state, mk(spark, [bike("08:00:00", "s-late")]), CFG)
    assert late.stats["late_bike_rows"] == 1 and late.rows is None


def test_rows_of_a_pending_snapshot_split_across_batches_are_kept(spark):
    """Stations of one bike snapshot in two batches, with newer MBTA and weather in
    between: the snapshot isn't settled until a newer bike snapshot arrives."""
    trains = full_snapshot("07:59:30", [("a", {"direction": 0, "arrival": "08:03:00"})]) \
        + full_snapshot("08:00:30", [], prefix="N")
    r1 = step(spark, JoinState(), mk(spark, [bike("08:00:00", "s-1")], trains, [wx("08:00:10", 1.0, "none")]), CFG)
    r2 = step(spark, r1.state, mk(spark, [bike("08:00:00", "s-2")]), CFG)
    assert r2.stats["late_bike_rows"] == 0
    assert set(rows_of(r2)) == {("s-2", at("08:00:00"))}


def test_same_bike_row_twice_in_one_batch_gives_one_row(spark):
    trains = full_snapshot("07:59:30", []) + full_snapshot("08:00:30", [], prefix="N")
    res = step(spark, JoinState(), mk(spark, [bike("08:00:00"), bike("08:00:00")], trains), CFG)
    assert res.rows.count() == 1


# ---------- the same table for any batch split ----------

def synthetic_records(lagging_bikes=False):
    """Stations A, B (shared stop) and C (no stop). Bike snapshots every minute
    08:00-08:20, MBTA every minute at :30 with every 4th snapshot incomplete, a
    gap 08:14:30-08:20:30 that makes bikes time out, a canceled trip, a
    duplicate, and one weather observation that arrives 4 minutes late."""
    bikes, trains, weather, arrivals = [], [], [], []
    base = at("08:00:00")
    for m in range(21):
        t = base + timedelta(minutes=m)
        for sid, stop in (("A", "place-a"), ("B", "place-a"), ("C", None)):
            bikes.append(bike(t, sid, stop, bikes=(m * 7 + len(sid)) % 15))
    for m in range(-3, 23):
        s = base + timedelta(minutes=m, seconds=30)
        if at("08:14:30") <= s < at("08:20:30"):
            continue
        size = 4
        snap = [
            train(s, "t1", size, "place-a", 0, arrival=s + timedelta(seconds=90 + 13 * (m % 5))),
            train(s, "t1", size, "place-b", 0, arrival=s + timedelta(seconds=300)),
            train(s, "t2", size, "place-a", 1, departure=s + timedelta(seconds=200 + 17 * (m % 3))),
            train(s, "t3", size, "place-a", 0, arrival=s + timedelta(seconds=40),
                  trip_status="CANCELED"),
            no_stop_trip(s, "t4", size),
        ]
        if m % 4 == 1:
            snap = snap[:-1]           # t4 missing: incomplete
        if m == 5:
            snap.append(dict(snap[0]))  # duplicate message
        trains.extend(snap)
    weather = [wx("06:30:00", 0.5, "none"), wx("07:50:00", 1.0, "rain"), wx("08:10:00", 2.0, "snow"),
               wx("08:16:00", None, "none")]    # no temperature: temp_c stays 2.0 from 08:10
    if lagging_bikes:
        weather.append(wx("08:05:20", 1.5, "rain"))
    for r in bikes:
        arrive = r["event_time"]
        if lagging_bikes and arrive == at("08:05:00") and r["station_id"] != "A":
            # the bike topic lags: B and C of 08:05 arrive after the newer
            # 08:05:20 weather and 08:05:30 MBTA snapshot (still before 08:06 bikes)
            arrive = at("08:05:45")
        arrivals.append((arrive, 0, "bikes", r))
    for r in trains:
        arrivals.append((r["event_time"], 1, "trains", r))
    for r in weather:
        late = timedelta(minutes=4) if r["event_time"] == at("08:10:00") else timedelta(0)
        arrivals.append((r["event_time"] + late, 2, "weather", r))
    arrivals.sort(key=lambda a: (a[0], a[1]))
    return bikes, trains, weather, [(src, r) for _, _, src, r in arrivals]


def split(spark, ordered, sizes):
    """Cut the ordered records into batches of the given sizes (cycled)."""
    batches, i, k = [], 0, 0
    while i < len(ordered):
        n = sizes[k % len(sizes)]
        chunk = ordered[i:i + n]
        i, k = i + n, k + 1
        by = {"bikes": [], "trains": [], "weather": []}
        for src, r in chunk:
            by[src].append(r)
        batches.append(mk(spark, by["bikes"], by["trains"], by["weather"]))
    return batches


def comparable(table):
    return {k: tuple(sorted(v.items())) for k, v in table.items()}


@pytest.mark.parametrize("sizes", [
    [10_000],                   # everything in one batch
    [40],                       # medium batches
    [7, 3, 11],                 # small uneven batches that split MBTA and bike snapshots
], ids=["one-batch", "batches-of-40", "small-uneven"])
def test_any_batch_split_gives_the_reference_table(spark, sizes):
    bikes, trains, weather, ordered = synthetic_records()
    expected = reference_table(bikes, trains, weather)
    _, table, stats = run_batches(spark, split(spark, ordered, sizes), CFG)
    assert sum(s["late_bike_rows"] for s in stats) == 0
    assert comparable(table) == comparable(expected)
    # the data really exercises the rules
    vals = list(expected.values())
    assert any(v["next_train_min_0"] is None and v["nearest_stop"] for v in vals)   # timeout / incomplete
    assert any(v["next_train_min_1"] is not None for v in vals)
    assert {v["precipitation"] for v in vals} == {"rain", "snow", "none"}
    assert any(v["precipitation"] == "none" and v["temp_c"] == 2.0 for v in vals)   # from two observations


def test_cut_inside_a_bike_snapshot_with_newer_mbta_and_weather_between(spark):
    """Station A of the 08:05 bike snapshot is in one batch together with newer
    weather (08:05:20) and a newer MBTA snapshot (08:05:30); B and C of 08:05
    come in the next batch. 08:05 must not settle before B and C arrive."""
    bikes, trains, weather, ordered = synthetic_records(lagging_bikes=True)
    cut = next(i for i, (src, r) in enumerate(ordered)
               if src == "bikes" and r["event_time"] == at("08:05:00") and r["station_id"] == "B")
    before = {src for src, r in ordered[:cut] if r["event_time"] > at("08:05:00")}
    assert before == {"trains", "weather"}            # newer MBTA and weather are in the first batch
    assert ordered[cut - 1][0] != "bikes"
    expected = reference_table(bikes, trains, weather)
    batches = split(spark, ordered[:cut], [10_000]) + split(spark, ordered[cut:], [10_000])
    _, table, stats = run_batches(spark, batches, CFG)
    assert sum(s["late_bike_rows"] for s in stats) == 0
    assert comparable(table) == comparable(expected)
    assert ("B", at("08:05:00")) in table and ("C", at("08:05:00")) in table
