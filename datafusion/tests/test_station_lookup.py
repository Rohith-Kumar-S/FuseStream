"""Step 4 station lookup tests on small hand-made data.

Run in the app container:  docker exec datafusion-app python3 -m pytest tests -q
The tests marked `postgres` use real (test_-prefixed) tables in the Compose Postgres.
"""

import json
import os
import zipfile
from datetime import datetime, timezone

import pytest

from jobs import station_lookup as sl

DEG_LAT_M = sl.EARTH_RADIUS_M * 3.141592653589793 / 180  # one degree of latitude in metres
BUILT_AT = datetime(2027, 1, 5, 12, 0, tzinfo=timezone.utc)


# ---------- hand-made inputs ----------

def write_gtfs(path, feed_version="Test feed, version T"):
    """Red (subway), Green-E (light rail, surface stop), Mattapan, a bus and a commuter rail route."""
    files = {
        "routes.txt": "route_id,route_type\nRed,1\nGreen-E,0\nMattapan,0\n1,3\nCR-Fitchburg,2\n",
        "trips.txt": "route_id,trip_id\nRed,r1\nRed,r2\nGreen-E,g1\nMattapan,m1\n1,b1\nCR-Fitchburg,c1\n",
        "stop_times.txt": (
            "trip_id,stop_id,stop_sequence\n"
            "r1,70061,1\nr1,70063,2\n"        # Red platforms at Alewife and Davis
            "r2,70062,1\n"                     # other direction platform at Davis
            "g1,70260,1\ng1,70063,2\n"         # Green-E surface stop (no parent) and a shared platform
            "m1,70261,1\n"                     # Mattapan platform
            "b1,1,1\n"                         # bus stop next to Davis
            "c1,FR-0064-01,1\n"                # commuter rail platform at Porter
        ),
        "stops.txt": (
            "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station,vehicle_type\n"
            "place-alfcl,Alewife,42.3960,-71.1420,1,,\n"
            "place-davis,Davis,42.3960,-71.1220,1,,\n"
            "place-matt,Mattapan,42.2680,-71.0920,1,,\n"
            "place-portr,Porter,42.3880,-71.1190,1,,\n"
            "70061,Alewife - Red,42.3961,-71.1421,0,place-alfcl,1\n"
            "70063,Davis - Red NB,42.3961,-71.1221,0,place-davis,1\n"
            "70062,Davis - Red SB,42.3959,-71.1219,0,place-davis,1\n"
            "70260,Heath Street,42.3290,-71.1110,0,,0\n"
            "70261,Mattapan - Platform,42.2681,-71.0921,0,place-matt,0\n"
            "1,Bus stop at Davis,42.3962,-71.1222,0,,3\n"
            "FR-0064-01,Porter - CR,42.3881,-71.1191,0,place-portr,2\n"
            # not in stop_times.txt: a terminal track (kept), and other modes at Davis (left out)
            "Alewife-01,Alewife,42.3962,-71.1407,0,place-alfcl,1\n"
            "FR-0040-01,Davis - CR,42.3962,-71.1223,0,place-davis,2\n"
            "davis-busway,Davis Busway,42.3963,-71.1224,0,place-davis,3\n"
            "davis-entrance,Davis - Entrance,42.3963,-71.1224,2,place-davis,\n"
        ),
        "directions.txt": (
            "route_id,direction_id,direction,direction_destination\n"
            "Red,0,South,Ashmont/Braintree\nRed,1,North,Alewife\n"
            "Green-E,0,West,Heath Street\nGreen-E,1,East,Medford/Tufts\n"
            "Mattapan,0,Outbound,Mattapan\nMattapan,1,Inbound,Ashmont\n"
            "1,0,Outbound,Harvard\n"
        ),
        "feed_info.txt": f'feed_publisher_name,feed_version\nMBTA,"{feed_version}"\n',
    }
    with zipfile.ZipFile(path, "w") as z:
        for name, text in files.items():
            z.writestr(name, text)
    return path


def station(sid, lat, lon, name=None):
    return {"station_id": sid, "name": name or f"Station {sid}", "lat": lat, "lon": lon}


STATIONS = [
    station("s-davis", 42.3965, -71.1225),     # ~60 m from Davis
    station("s-heath", 42.3290, -71.1155),     # ~370 m from Heath Street
    station("s-far", 42.5190, -70.8960),       # Salem, km away from everything
]
STATUS = [
    {"station_id": "s-davis", "is_installed": 1, "is_renting": 1},
    {"station_id": "s-heath", "is_installed": 1, "is_renting": 0},
    {"station_id": "s-far", "is_installed": 0, "is_renting": 0},
]


def write_folder(folder, stations=STATIONS, status=STATUS, gtfs=True):
    os.makedirs(folder, exist_ok=True)
    with open(os.path.join(folder, sl.INFO_FILE), "w") as f:
        json.dump({"data": {"stations": stations}}, f)
    with open(os.path.join(folder, sl.STATUS_FILE), "w") as f:
        json.dump({"data": {"stations": status}}, f)
    if gtfs:
        write_gtfs(os.path.join(folder, sl.GTFS_FILE))
    return str(folder)


@pytest.fixture
def small_floors(monkeypatch):
    """The real floors (100 stations, 50 stops) are for real feeds, not 3-row fixtures."""
    monkeypatch.setattr(sl, "MIN_STATIONS", 1)
    monkeypatch.setattr(sl, "MIN_PARENT_STOPS", 1)


class RecordingStore:
    def __init__(self):
        self.calls = []

    def replace(self, lookup_rows, platform_rows, direction_rows):
        self.calls.append((lookup_rows, platform_rows, direction_rows))


# ---------- distance and matching ----------

def test_haversine_known_distances():
    assert sl.haversine_m(0, 0, 1, 0) == pytest.approx(DEG_LAT_M, rel=1e-9)   # 1 degree of latitude
    assert sl.haversine_m(42.36, -71.06, 42.36, -71.06) == 0
    # Park Street to Kendall/MIT is about 2.1 km in a straight line
    assert sl.haversine_m(42.35639, -71.0624, 42.36249, -71.08617) == pytest.approx(2063, abs=15)
    assert sl.haversine_m(42.0, -71.0, 42.1, -71.2) == pytest.approx(sl.haversine_m(42.1, -71.2, 42.0, -71.0))


def test_nearest_stop_picks_closest():
    parents = {"near": ("Near", 42.3010, -71.0), "far": ("Far", 42.3100, -71.0)}
    dist, sid = sl.nearest_stop(42.3000, -71.0, parents)
    assert sid == "near"
    assert dist == pytest.approx(0.001 * DEG_LAT_M, rel=1e-6)


def test_tie_goes_to_lower_stop_id():
    # two stop IDs at the same point: equal distance, so the lower ID wins
    parents = {"place-b": ("B", 42.301, -71.0), "place-a": ("A", 42.301, -71.0)}
    assert sl.nearest_stop(42.3, -71.0, parents)[1] == "place-a"


def test_beyond_limit_is_empty_and_exactly_at_limit_matches():
    parents = {"place-x": ("X", 42.3045, -71.0)}
    stations = [{"station_id": "s1", "station_name": "S1", "lat": 42.3, "lon": -71.0}]
    d = sl.haversine_m(42.3, -71.0, 42.3045, -71.0)  # ~500 m

    at_limit, _ = sl.match_stations(stations, parents, d)
    assert at_limit[0]["nearest_stop"] == "place-x"
    assert at_limit[0]["stop_name"] == "X"
    assert at_limit[0]["stop_distance_m"] == pytest.approx(d, abs=0.05)

    beyond, nearest = sl.match_stations(stations, parents, d - 0.01)
    assert beyond[0]["nearest_stop"] is None
    assert beyond[0]["stop_name"] is None
    assert beyond[0]["stop_distance_m"] is None
    assert nearest["s1"] == pytest.approx(d)  # still known for the summary
    assert beyond[0]["station_id"] == "s1" and beyond[0]["lat"] == 42.3  # station kept


# ---------- GTFS ----------

def test_platforms_map_to_parent_and_only_rapid_routes(tmp_path):
    platforms, parents, version = sl.load_gtfs(write_gtfs(tmp_path / "g.zip"))
    assert platforms == {
        "70061": ("place-alfcl", ["Red"]),
        "70062": ("place-davis", ["Red"]),
        "70063": ("place-davis", ["Green-E", "Red"]),
        "70260": ("70260", ["Green-E"]),         # surface stop without a parent is its own parent
        "70261": ("place-matt", ["Mattapan"]),
        "Alewife-01": ("place-alfcl", []),         # terminal track only the live feed uses
    }
    assert "1" not in platforms and "FR-0064-01" not in platforms  # bus and commuter rail
    assert "FR-0040-01" not in platforms and "davis-busway" not in platforms  # other modes at Davis
    assert "davis-entrance" not in platforms                                 # not a platform
    assert set(parents) == {"place-alfcl", "place-davis", "70260", "place-matt"}
    assert "place-portr" not in parents                              # commuter rail only
    assert parents["place-davis"] == ("Davis", 42.3960, -71.1220)    # parent's own coordinates
    assert version == "Test feed, version T"


def test_stop_missing_from_stops_txt_fails(tmp_path):
    path = write_gtfs(tmp_path / "g.zip")
    # rebuild with a stop_times row pointing at an unknown stop
    with zipfile.ZipFile(path) as z:
        files = {n: z.read(n).decode() for n in z.namelist()}
    files["stop_times.txt"] += "r1,99999,3\n"
    with zipfile.ZipFile(path, "w") as z:
        for n, t in files.items():
            z.writestr(n, t)
    with pytest.raises(sl.StationLookupError, match="99999"):
        sl.load_gtfs(path)


def test_directions_name_each_stop_direction(tmp_path):
    path = write_gtfs(tmp_path / "g.zip")
    platforms, _, _ = sl.load_gtfs(path)
    directions = sl.load_directions(path)
    assert ("1", 0) not in directions                                   # bus route left out
    rows = {(r["stop_id"], r["direction_id"]): r for r in sl.stop_direction_rows(platforms, directions)}
    assert rows[("place-alfcl", 1)]["label"] == "Alewife" and not rows[("place-alfcl", 1)]["shared"]
    davis0 = rows[("place-davis", 0)]                                   # Red and Green-E share Davis
    assert davis0["label"] == "Heath Street · Ashmont/Braintree" and davis0["shared"]
    assert davis0["routes"] == "Green-E,Red"
    assert rows[("place-matt", 0)]["label"] == "Mattapan"
    assert len(rows) == 8                                               # 4 parent stops x 2 directions


def test_green_trunk_label_names_line_and_way():
    directions = {
        ("Green-B", 0): ("West", "Boston College"), ("Green-C", 0): ("West", "Cleveland Circle"),
        ("Green-D", 0): ("West", "Riverside"), ("Red", 0): ("South", "Ashmont/Braintree"),
        ("Green-B", 1): ("East", "Government Center"), ("Green-C", 1): ("East", "Government Center"),
        ("Mattapan", 1): ("Inbound", "Ashmont"),
    }
    assert sl.direction_label(["Green-B", "Green-C", "Green-D"], 0, directions) == "Green Line westbound"
    assert sl.direction_label(["Green-B", "Green-C"], 0, directions) == "Boston College or Cleveland Circle"
    assert sl.direction_label(["Green-B", "Green-C"], 1, directions) == "Government Center"   # same place once
    assert (sl.direction_label(["Green-B", "Green-C", "Green-D", "Red"], 0, directions)
            == "Green Line westbound · Ashmont/Braintree")
    assert sl.direction_label(["Red"], 1, directions) is None


def test_missing_directions_file_fails(tmp_path):
    path = write_gtfs(tmp_path / "g.zip")
    with zipfile.ZipFile(path) as z:
        files = {n: z.read(n).decode() for n in z.namelist() if n != "directions.txt"}
    with zipfile.ZipFile(path, "w") as z:
        for n, t in files.items():
            z.writestr(n, t)
    with pytest.raises(sl.StationLookupError, match="directions"):
        sl.load_directions(path)


# ---------- build ----------

def test_build_rows_and_summary(tmp_path, small_floors):
    rows, platform_rows, direction_rows, summary = sl.build(write_folder(tmp_path / "in"), 800, BUILT_AT)
    by_id = {r["station_id"]: r for r in rows}
    assert set(by_id) == {"s-davis", "s-heath", "s-far"}                  # every station, installed or not
    assert by_id["s-davis"]["nearest_stop"] == "place-davis"
    assert by_id["s-heath"]["nearest_stop"] == "70260"                     # Green Line surface stop
    assert by_id["s-far"]["nearest_stop"] is None
    assert all(r["max_distance_m"] == 800 and r["built_at"] == BUILT_AT for r in rows)
    assert all(r["gtfs_feed_version"] == "Test feed, version T" for r in rows)
    assert {r["platform_stop_id"]: r["parent_stop_id"] for r in platform_rows}["70062"] == "place-davis"
    routes = {r["platform_stop_id"]: r["routes"] for r in platform_rows}
    assert routes["70063"] == "Green-E,Red"
    assert routes["Alewife-01"] is None
    assert summary["installed"] == 2
    assert summary["installed_within"][300] == 1 and summary["installed_within"][500] == 2
    assert summary["matched"] == 2
    assert summary["stop_directions"] == len(direction_rows) == 8

    rows500, _, _, _ = sl.build(write_folder(tmp_path / "in"), 300, BUILT_AT)
    assert {r["station_id"]: r["nearest_stop"] for r in rows500}["s-heath"] is None


# ---------- failures leave the existing tables alone ----------

def test_download_failure_never_touches_the_tables(tmp_path):
    store = RecordingStore()

    def failing_fetch(url, dest):
        raise sl.StationLookupError(f"download failed: {url}")

    with pytest.raises(sl.StationLookupError):
        sl.run(800, static_root=str(tmp_path), store_factory=lambda: store, fetch=failing_fetch, now=BUILT_AT)
    assert store.calls == []


def test_second_download_failing_never_touches_the_tables(tmp_path, small_floors):
    store = RecordingStore()
    src = write_folder(tmp_path / "src")

    def fetch(url, dest):
        if url == sl.GTFS_URL:
            raise sl.StationLookupError("download failed: gtfs")
        with open(os.path.join(src, os.path.basename(dest)), "rb") as f, open(dest, "wb") as out:
            out.write(f.read())

    with pytest.raises(sl.StationLookupError):
        sl.run(800, static_root=str(tmp_path / "static"), store_factory=lambda: store, fetch=fetch, now=BUILT_AT)
    assert store.calls == []


@pytest.mark.parametrize("break_it", ["corrupt_zip", "bad_json", "too_few_stations", "duplicate_ids"])
def test_bad_inputs_never_touch_the_tables(tmp_path, monkeypatch, break_it):
    if break_it != "too_few_stations":
        monkeypatch.setattr(sl, "MIN_STATIONS", 1)
        monkeypatch.setattr(sl, "MIN_PARENT_STOPS", 1)
    folder = write_folder(tmp_path / "in")
    if break_it == "corrupt_zip":
        with open(os.path.join(folder, sl.GTFS_FILE), "wb") as f:
            f.write(b"PK\x03\x04 truncated")
    elif break_it == "bad_json":
        with open(os.path.join(folder, sl.INFO_FILE), "w") as f:
            f.write('{"data": {"stations": [')
    elif break_it == "too_few_stations":
        pass  # the real floor of 100 stations is not lowered here
    elif break_it == "duplicate_ids":
        write_folder(folder, stations=STATIONS + [STATIONS[0]])
    store = RecordingStore()
    with pytest.raises(sl.StationLookupError):
        sl.run(800, input_dir=folder, store_factory=lambda: store, now=BUILT_AT)
    assert store.calls == []


def test_failed_download_leaves_no_partial_file(tmp_path):
    dest = tmp_path / "station_information.json"
    missing = (tmp_path / "nope.json").as_uri()
    with pytest.raises(sl.StationLookupError):
        sl.download(missing, str(dest), tries=2, sleep=lambda s: None)
    assert os.listdir(tmp_path) == []

    good = tmp_path / "src.json"
    good.write_text('{"ok": true}')
    sl.download(good.as_uri(), str(dest), sleep=lambda s: None)
    assert dest.read_text() == '{"ok": true}'
    assert not [n for n in os.listdir(tmp_path) if n.endswith(".part")]


# ---------- PostgreSQL: the swap is all or nothing ----------

needs_postgres = pytest.mark.skipif("POSTGRES_DB" not in os.environ, reason="needs the Compose Postgres")
T_LOOKUP, T_PLATFORMS, T_DIRECTIONS = "test_station_stop_lookup", "test_stop_platforms", "test_stop_directions"


@pytest.fixture
def store(spark):
    url = f"jdbc:postgresql://rk-postgres:5432/{os.environ['POSTGRES_DB']}"
    st = sl.LookupStore(spark, url, os.environ["POSTGRES_USER"], os.environ["POSTGRES_PASSWORD"],
                        lookup_table=T_LOOKUP, platforms_table=T_PLATFORMS, directions_table=T_DIRECTIONS)
    yield st
    conn = st.connect()
    try:
        st._execute(conn, [f"DROP TABLE IF EXISTS {t}" for t in (T_LOOKUP, T_PLATFORMS, T_DIRECTIONS)]
                    + [f"DROP TABLE IF EXISTS {st.staging(t)}" for t in (T_LOOKUP, T_PLATFORMS, T_DIRECTIONS)])
    finally:
        conn.close()


def query(store, sql):
    conn = store.connect()
    try:
        rs = conn.createStatement().executeQuery(sql)
        n = rs.getMetaData().getColumnCount()
        out = []
        while rs.next():
            out.append(tuple(rs.getString(i) for i in range(1, n + 1)))
        return out
    finally:
        conn.close()


def snapshot(store):
    return (
        query(store, f"SELECT * FROM {T_LOOKUP} ORDER BY station_id"),
        query(store, f"SELECT * FROM {T_PLATFORMS} ORDER BY platform_stop_id"),
        query(store, f"SELECT * FROM {T_DIRECTIONS} ORDER BY stop_id, direction_id"),
    )


def tables_like(store, pattern):
    return [r[0] for r in query(store, f"SELECT tablename FROM pg_tables WHERE tablename LIKE '{pattern}' ORDER BY 1")]


@pytest.fixture
def built(tmp_path, small_floors):
    rows, platforms, directions, _ = sl.build(write_folder(tmp_path / "in"), 800, BUILT_AT)
    return rows, platforms, directions


@needs_postgres
def test_replace_writes_explicit_types_in_utc(store, built):
    store.replace(*built)
    lookup, platforms, directions = snapshot(store)
    assert len(lookup) == 3 and len(platforms) == 6 and len(directions) == 8
    assert ("place-davis", "0", "Heath Street · Ashmont/Braintree", "Green-E,Red", "t") in directions
    davis = [r for r in lookup if r[0] == "s-davis"][0]
    assert davis[4] == "place-davis" and davis[9] == "2027-01-05 12:00:00+00"
    assert [r for r in lookup if r[0] == "s-far"][0][4:7] == (None, None, None)
    types = dict(query(store, f"SELECT column_name, data_type FROM information_schema.columns "
                              f"WHERE table_name = '{T_LOOKUP}'"))
    assert types["built_at"] == "timestamp with time zone"
    assert types["stop_distance_m"] == "double precision" and types["max_distance_m"] == "integer"


@needs_postgres
def test_replace_twice_replaces_rows(store, built, tmp_path):
    store.replace(*built)
    rows, platforms, directions = built
    store.replace(rows[:1], platforms[:2], directions[:3])  # the second run must not trip over index names
    lookup, plats, dirs = snapshot(store)
    assert len(lookup) == 1 and len(plats) == 2 and len(dirs) == 3
    assert tables_like(store, "test_%staging") == []


@needs_postgres
def test_write_failure_keeps_existing_tables(store, built, monkeypatch):
    store.replace(*built)
    before = snapshot(store)
    calls = []
    real_write = store._write

    def write_then_fail(table, rows, schema):
        calls.append(table)
        if len(calls) == 2:  # the lookup staging table is loaded, then the platforms write fails
            raise RuntimeError("simulated JDBC failure")
        real_write(table, rows, schema)

    monkeypatch.setattr(store, "_write", write_then_fail)
    with pytest.raises(RuntimeError, match="simulated"):
        store.replace(built[0][:1], built[1][:1], built[2][:1])
    assert snapshot(store) == before
    assert tables_like(store, "test_%staging") == []


@needs_postgres
def test_failure_inside_swap_rolls_back(store, built, monkeypatch):
    store.replace(*built)
    before = snapshot(store)
    real = store.swap_statements
    # fail after both live tables were dropped and the staging tables renamed
    monkeypatch.setattr(store, "swap_statements", lambda: real() + ["SELECT 1/0"])
    with pytest.raises(Exception, match="division by zero"):
        store.replace(built[0][:1], built[1][:1], built[2][:1])
    assert snapshot(store) == before
    assert tables_like(store, "test_%staging") == []


@needs_postgres
def test_short_staging_table_is_not_swapped_in(store, built, monkeypatch):
    store.replace(*built)
    before = snapshot(store)
    real_write = store._write
    monkeypatch.setattr(store, "_write", lambda table, rows, schema: real_write(table, rows[:-1], schema))
    with pytest.raises(sl.StationLookupError, match="expected"):
        store.replace(*built)
    assert snapshot(store) == before
