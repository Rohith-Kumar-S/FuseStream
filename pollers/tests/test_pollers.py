"""Unit tests for the pollers on small hand-made feeds (no network, no Kafka)."""

import copy
import gzip
import io
import json
import urllib.error

import pytest

import bikes
import common
import mbta
import weather

FETCHED = "2027-01-05T13:15:04Z"


# ---------- hand-made feeds ----------

BIKES_FEED = {
    "last_updated": 1799154900,  # 2027-01-05T13:15:00Z
    "ttl": 60,
    "version": "1.1",
    "data": {"stations": [
        {"station_id": "A", "num_bikes_available": 3, "num_docks_available": 9, "is_installed": 1, "is_renting": 1, "last_reported": 1799154880},
        {"station_id": "B", "num_bikes_available": 0, "num_docks_available": 15, "is_installed": 0, "is_renting": 0, "last_reported": 86400},
    ]},
}


def trip(trip_id, route, direction=0, stops=(("70061", 1799155200),)):
    return {
        "id": trip_id,
        "trip_update": {
            "timestamp": 1799154890,
            "trip": {"trip_id": trip_id, "route_id": route, "direction_id": direction, "start_date": "20270105"},
            "stop_time_update": [{"stop_id": s, "stop_sequence": i + 1, "arrival": {"time": t}} for i, (s, t) in enumerate(stops)],
        },
    }


MBTA_FEED = {
    "header": {"timestamp": 1799154900, "gtfs_realtime_version": "2.0", "incrementality": "FULL_DATASET"},
    "entity": [
        trip("R1", "Red"),
        trip("O1", "Orange", 1),
        trip("ADDED-9", "Green-E"),
        trip("BUS1", "1"),          # bus: dropped
        trip("CR1", "CR-Fitchburg"),  # commuter rail: dropped
    ],
}

WEATHER_FEED = {
    "type": "Feature",
    "properties": {
        "stationId": "KBOS",
        "timestamp": "2027-01-05T12:54:00+00:00",
        "textDescription": "Light Snow",
        "presentWeather": [{"intensity": "light", "weather": "snow"}],
        "temperature": {"unitCode": "wmoUnit:degC", "value": -1.1, "qualityControl": "V"},
    },
}


# ---------- common ----------

def test_utc_iso_accepts_epoch_rfc3339_and_z():
    assert common.utc_iso(1799154900) == "2027-01-05T13:15:00Z"
    assert common.utc_iso("2027-01-05T08:15:00-05:00") == "2027-01-05T13:15:00Z"
    assert common.utc_iso("2027-01-05T13:15:00Z") == "2027-01-05T13:15:00Z"


def test_utc_iso_rejects_naive_text():
    with pytest.raises(ValueError):
        common.utc_iso("2027-01-05T13:15:00")


def test_wrap_has_plan_fields_in_order():
    msg = common.wrap("bikes", "2027-01-05T13:15:00Z", FETCHED, {"x": 1})
    assert list(msg) == ["source", "event_time", "fetched_at", "payload"]
    msg = common.wrap("mbta", "t", "f", {}, snapshot_size=3)
    assert list(msg) == ["source", "event_time", "fetched_at", "snapshot_size", "payload"]


def test_change_gate_skips_repeats_and_restart_resends():
    gate = common.ChangeGate()
    assert gate.is_new(1) and not gate.is_new(1) and gate.is_new(2)
    assert common.ChangeGate().is_new(2)  # a restarted poller has no memory, so it resends


def test_raw_writer_path_and_append(tmp_path):
    raw = common.RawWriter(str(tmp_path))
    p1 = raw.write("bikes", "2027-01-05T13:15:00Z", [{"a": 1}])
    p2 = raw.write("bikes", "2027-01-05T13:16:00Z", [{"a": 2}, {"a": 3}])
    assert p1 == p2 == str(tmp_path / "bikes" / "2027-01-05" / "13.jsonl.gz")
    with gzip.open(p1, "rt") as f:  # several appended gzip members read as one stream
        assert [json.loads(line)["a"] for line in f] == [1, 2, 3]
    assert raw.path_for("mbta", "2027-01-06T00:00:01Z").endswith("mbta/2027-01-06/00.jsonl.gz".replace("/", common.os.sep))


class FakeResponse(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def test_fetch_json_retries_then_succeeds(monkeypatch):
    calls, sleeps = [], []

    def fake_urlopen(req, timeout):
        calls.append(req.get_header("User-agent"))
        if len(calls) < 3:
            raise urllib.error.URLError("boom")
        return FakeResponse(b'{"ok": true}')

    monkeypatch.setattr(common.urllib.request, "urlopen", fake_urlopen)
    assert common.fetch_json("http://x", "ua-test", sleep=sleeps.append) == {"ok": True}
    assert calls == ["ua-test"] * 3 and sleeps == [1.0, 2.0]


def test_fetch_json_gives_up_after_tries(monkeypatch):
    monkeypatch.setattr(common.urllib.request, "urlopen", lambda req, timeout: (_ for _ in ()).throw(urllib.error.URLError("down")))
    with pytest.raises(common.FetchError):
        common.fetch_json("http://x", "ua", tries=3, sleep=lambda s: None)


def test_run_poller_keeps_going_after_errors():
    results = iter([common.FetchError("down"), RuntimeError("bad json"), None])
    done = []

    def poll_once():
        r = next(results)
        if r:
            raise r
        done.append(True)

    common.run_poller("t", 0, poll_once, sleep=lambda s: None, max_cycles=3)
    assert done == [True]


# ---------- bikes ----------

def test_bikes_one_message_per_station_with_feed_event_time():
    event_time, items = bikes.build_messages(BIKES_FEED, FETCHED)
    assert event_time == "2027-01-05T13:15:00Z"
    assert [k for k, _ in items] == ["A", "B"]
    _, msg = items[1]
    assert msg["source"] == "bikes" and msg["event_time"] == event_time and msg["fetched_at"] == FETCHED
    assert msg["payload"] == BIKES_FEED["data"]["stations"][1]  # left as it is; filtering happens in DataFusion


# ---------- MBTA ----------

def test_mbta_keeps_only_rapid_transit_and_leaves_nesting():
    event_time, items = mbta.build_messages(MBTA_FEED, FETCHED)
    assert event_time == "2027-01-05T13:15:00Z"
    assert [k for k, _ in items] == ["R1", "O1", "ADDED-9"]
    assert items[0][1]["payload"] == MBTA_FEED["entity"][0]
    assert all(m["snapshot_size"] == 3 for _, m in items)


def test_mbta_event_time_is_header_timestamp_not_trip_timestamp():
    _, items = mbta.build_messages(MBTA_FEED, FETCHED)
    msg = items[0][1]
    assert msg["event_time"] == "2027-01-05T13:15:00Z"
    assert msg["payload"]["trip_update"]["timestamp"] == 1799154890  # kept in the payload


def test_mbta_duplicate_trip_in_feed_counts_once():
    feed = copy.deepcopy(MBTA_FEED)
    feed["entity"].append(trip("R1", "Red", stops=(("70063", 1799155300),)))
    _, items = mbta.build_messages(feed, FETCHED)
    assert len(items) == 3 and all(m["snapshot_size"] == 3 for _, m in items)
    assert dict(items)["R1"]["payload"]["trip_update"]["stop_time_update"][0]["stop_id"] == "70063"


def test_resent_snapshot_after_restart_does_not_change_counts():
    _, items = mbta.build_messages(MBTA_FEED, FETCHED)
    once = [m for _, m in items]
    # restart: the new poller resends the same pull (later fetched_at), sometimes repeated again
    resent = [dict(m, fetched_at="2027-01-05T13:16:30Z") for m in once]
    counts_once = mbta.snapshot_counts(once)
    counts_dup = mbta.snapshot_counts(once + resent + resent)
    assert counts_once == counts_dup == {"2027-01-05T13:15:00Z": (3, 3, True)}


def test_partial_snapshot_is_not_full_and_duplicates_do_not_fill_it():
    _, items = mbta.build_messages(MBTA_FEED, FETCHED)
    msgs = [m for _, m in items]
    partial = [msgs[0], msgs[0], msgs[1], msgs[1]]  # 4 messages but only 2 distinct trips
    assert mbta.snapshot_counts(partial) == {"2027-01-05T13:15:00Z": (2, 3, False)}


def test_snapshot_counts_keeps_pulls_apart():
    _, a = mbta.build_messages(MBTA_FEED, FETCHED)
    later = copy.deepcopy(MBTA_FEED)
    later["header"]["timestamp"] += 30
    later["entity"] = later["entity"][:1]
    _, b = mbta.build_messages(later, FETCHED)
    counts = mbta.snapshot_counts([m for _, m in a] + [m for _, m in b])
    assert counts == {"2027-01-05T13:15:00Z": (3, 3, True), "2027-01-05T13:15:30Z": (1, 1, True)}


# ---------- weather ----------

def test_weather_event_time_is_observation_time_and_payload_is_full_response():
    event_time, items = weather.build_messages(WEATHER_FEED, FETCHED)
    assert event_time == "2027-01-05T12:54:00Z"
    key, msg = items[0]
    assert key == "KBOS" and msg["payload"] == WEATHER_FEED
