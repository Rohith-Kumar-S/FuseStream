"""Unit tests for the replay script on small hand-made raw files (no Kafka, no MongoDB)."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

import replay
from common import RawWriter, utc_iso, wrap

UTC = timezone.utc
FETCHED = "2027-01-05T00:00:00Z"


def t(hh, mm, ss=0, day=5):
    return datetime(2027, 1, day, hh, mm, ss, tzinfo=UTC)


def bike(at, sid="A"):
    return wrap("bikes", utc_iso(at), FETCHED, {"station_id": sid, "num_bikes_available": 1})


def mbta(at, trip_id="R1", size=1):
    return wrap("mbta", utc_iso(at), FETCHED, {"id": trip_id, "trip_update": {"trip": {"trip_id": trip_id, "route_id": "Red"}}}, snapshot_size=size)


def weather(at):
    return wrap("weather", utc_iso(at), FETCHED, {"properties": {"stationId": "KBOS", "timestamp": utc_iso(at)}})


def write_all(root, messages):
    raw = RawWriter(str(root))
    for m in messages:
        raw.write(m["source"], m["event_time"], [m])


def times(msgs, source=None):
    return [m["event_time"] for m in msgs if source is None or m["source"] == source]


# ---------- window ----------

def test_parse_window_uses_boston_local_time():
    s, e = replay.parse_window("2027-01-05", "07:00", "10:00")
    assert (s, e) == (t(12, 0), t(15, 0))  # EST is UTC-5


def test_parse_window_rejects_end_before_start():
    with pytest.raises(ValueError):
        replay.parse_window("2027-01-05", "10:00", "07:00")


def test_window_crossing_midnight_utc_reads_both_dates(tmp_path):
    # 18:30-19:30 Boston = 23:30-00:30 UTC, spread over two UTC date folders
    write_all(tmp_path, [bike(t(23, 40)), bike(t(0, 10, day=6)), bike(t(0, 40, day=6))])
    s, e = replay.parse_window("2027-01-05", "18:30", "19:30")
    msgs, _ = replay.select_messages(str(tmp_path), s, e)
    assert times(msgs) == ["2027-01-05T23:40:00Z", "2027-01-06T00:10:00Z"]


# ---------- lead-in and tail ----------

def test_lead_in_weather_2h_and_mbta_5min_but_no_early_bikes(tmp_path):
    start, end = t(12, 0), t(12, 30)
    write_all(tmp_path, [
        weather(t(9, 59)), weather(t(10, 0)),           # 2h01m before: out, exactly 2h: in
        mbta(t(11, 54), "M0"), mbta(t(11, 55), "M1"),   # 6 min before: out, 5 min: in
        bike(t(11, 59)), bike(t(12, 0)),                # bikes before start: out
    ])
    msgs, stats = replay.select_messages(str(tmp_path), start, end)
    assert times(msgs, "weather") == ["2027-01-05T10:00:00Z"]
    assert times(msgs, "mbta") == ["2027-01-05T11:55:00Z"]
    assert times(msgs, "bikes") == ["2027-01-05T12:00:00Z"]
    assert stats["counts"]["weather"]["lead_in"] == 1 and stats["counts"]["mbta"]["lead_in"] == 1


def test_mbta_tail_lets_the_last_bike_snapshot_be_written(tmp_path):
    """Step 5 writes a bike row only after an MBTA snapshot newer than it arrives.
    The last bike snapshot (12:29) needs the MBTA snapshot from after the end (12:30:20)."""
    start, end = t(12, 0), t(12, 30)
    write_all(tmp_path, [
        bike(t(12, 29)), mbta(t(12, 28, 50)),
        mbta(t(12, 30, 20), "M2"),      # within 2 min after end: in
        mbta(t(12, 32, 1), "M3"),       # just over 2 min after end: out
        bike(t(12, 30)), weather(t(12, 31)),  # bikes and weather after end: out
    ])
    msgs, stats = replay.select_messages(str(tmp_path), start, end)
    assert times(msgs, "mbta") == ["2027-01-05T12:28:50Z", "2027-01-05T12:30:20Z"]
    assert times(msgs, "bikes") == ["2027-01-05T12:29:00Z"]
    assert times(msgs, "weather") == []
    last_bike = max(times(msgs, "bikes"))
    assert any(et > last_bike for et in times(msgs, "mbta"))
    assert stats["counts"]["mbta"]["tail"] == 1


# ---------- order and duplicates ----------

def test_order_is_event_time_then_weather_mbta_bikes_then_file_order(tmp_path):
    same = t(12, 5)
    write_all(tmp_path, [bike(same, "B"), bike(same, "A"), mbta(same), weather(same), bike(t(12, 1))])
    msgs, _ = replay.select_messages(str(tmp_path), t(12, 0), t(12, 30))
    assert [(m["source"], replay.message_key(m)) for m in msgs] == [
        ("bikes", "A"), ("weather", "KBOS"), ("mbta", "R1"), ("bikes", "B"), ("bikes", "A")]
    assert times(msgs)[0] == "2027-01-05T12:01:00Z"


def test_exact_repeats_are_dropped_keeping_the_first(tmp_path):
    first = bike(t(12, 1))
    resent = dict(first, fetched_at="2027-01-05T12:03:00Z")  # restarted poller resends the snapshot
    write_all(tmp_path, [first, mbta(t(12, 1)), resent, mbta(t(12, 1)), bike(t(12, 2))])
    msgs, stats = replay.select_messages(str(tmp_path), t(12, 0), t(12, 30))
    assert stats["duplicates_dropped"] == 2
    assert [m["fetched_at"] for m in msgs if m["source"] == "bikes"] == [FETCHED, FETCHED]
    assert times(msgs, "bikes") == ["2027-01-05T12:01:00Z", "2027-01-05T12:02:00Z"]


def test_same_files_give_the_same_sequence(tmp_path):
    write_all(tmp_path, [bike(t(12, m), s) for m in range(5) for s in "BA"] + [mbta(t(12, m, 30)) for m in range(5)])
    a, _ = replay.select_messages(str(tmp_path), t(12, 0), t(12, 30))
    b, _ = replay.select_messages(str(tmp_path), t(12, 0), t(12, 30))
    assert a == b


# ---------- pacing ----------

def test_schedule_sends_lead_in_at_once_then_paces_by_event_time():
    msgs = [weather(t(11, 0)), mbta(t(11, 58)), bike(t(12, 0)), bike(t(12, 0), "B"), mbta(t(12, 0, 30)), bike(t(12, 1))]
    plan = replay.schedule(msgs, t(12, 0), speed=30)
    assert [(o, len(g)) for o, g in plan] == [(0.0, 1), (0.0, 1), (0.0, 2), (1.0, 1), (2.0, 1)]


def test_schedule_max_speed_has_no_waits():
    msgs = [bike(t(12, m)) for m in range(3)]
    assert [o for o, _ in replay.schedule(msgs, t(12, 0), speed=None)] == [0.0, 0.0, 0.0]


# ---------- topic safety ----------

def test_only_replay_topics_may_be_touched():
    assert replay.check_replay_topic("replay.bikes") == "replay.bikes"
    for bad in ("live.bikes", "live.mbta", "bikes", "replay.", "xreplay.bikes", "__consumer_offsets"):
        with pytest.raises(ValueError):
            replay.check_replay_topic(bad)


class FakeFuture:
    def __init__(self, error=None):
        self.error = error

    def result(self):
        if self.error:
            raise self.error
        return None


class FakeAdmin:
    """Mimics confluent_kafka AdminClient. Deleted topics linger for `lag` list calls,
    like Kafka's asynchronous deletion."""

    def __init__(self, topics, lag=2, marked_for_deletion=0):
        self.topics = set(topics)
        self.lag = lag
        self.pending_delete = {}
        self.calls = []
        # Kafka quirk seen in the real run: a topic gone from the metadata can still be
        # "marked for deletion" on the broker for a few more create attempts.
        self.marked_for_deletion = marked_for_deletion

    def list_topics(self, timeout=None):
        for name in list(self.pending_delete):
            self.pending_delete[name] -= 1
            if self.pending_delete[name] <= 0:
                self.topics.discard(name)
                del self.pending_delete[name]
        self.calls.append(("list", frozenset(self.topics)))
        return SimpleNamespace(topics={n: None for n in self.topics})

    def delete_topics(self, names):
        self.calls.append(("delete", tuple(names)))
        for n in names:
            self.pending_delete[n] = self.lag
        return {n: FakeFuture() for n in names}

    def create_topics(self, new_topics):
        names = tuple(new_topics)
        assert not (set(names) & self.topics), "created a topic that still exists"
        self.calls.append(("create", names))
        if self.marked_for_deletion > 0:
            self.marked_for_deletion -= 1
            return {n: FakeFuture(RuntimeError(f"TOPIC_ALREADY_EXISTS: Topic '{n}' is marked for deletion.")) for n in names}
        self.topics |= set(names)
        return {n: FakeFuture() for n in names}


def test_reset_deletes_only_replay_topics_and_waits_before_recreating():
    live = {"live.bikes", "live.mbta", "live.weather"}
    admin = FakeAdmin(live | {"replay.bikes", "replay.mbta"}, lag=3)
    replay.TopicResetter(admin, new_topic=lambda n: n, sleep=lambda s: None).reset(list(replay.REPLAY_TOPICS.values()))
    deletes = [c for c in admin.calls if c[0] == "delete"]
    assert deletes == [("delete", ("replay.mbta", "replay.bikes"))] or deletes == [("delete", ("replay.bikes", "replay.mbta"))]
    i_create = next(i for i, c in enumerate(admin.calls) if c[0] == "create")
    lists_before_create = [c[1] for c in admin.calls[:i_create] if c[0] == "list"]
    assert not ({"replay.bikes", "replay.mbta"} & lists_before_create[-1])  # gone before recreating
    assert live <= admin.topics  # live topics untouched
    assert set(replay.REPLAY_TOPICS.values()) <= admin.topics


def test_reset_refuses_a_live_topic_without_deleting_anything():
    admin = FakeAdmin({"live.bikes", "replay.bikes"})
    with pytest.raises(ValueError):
        replay.TopicResetter(admin, new_topic=lambda n: n, sleep=lambda s: None).reset(["replay.bikes", "live.bikes"])
    assert not any(c[0] in ("delete", "create") for c in admin.calls)
    assert {"live.bikes", "replay.bikes"} == admin.topics


def test_reset_retries_create_while_broker_still_marks_topic_for_deletion():
    admin = FakeAdmin({"replay.bikes", "live.bikes"}, lag=1, marked_for_deletion=3)
    replay.TopicResetter(admin, new_topic=lambda n: n, sleep=lambda s: None).reset(["replay.bikes"])
    assert [c for c in admin.calls if c[0] == "create"] == [("create", ("replay.bikes",))] * 4
    assert {"replay.bikes", "live.bikes"} == admin.topics


def test_reset_times_out_if_topic_stays_marked_for_deletion():
    admin = FakeAdmin({"replay.bikes"}, lag=1, marked_for_deletion=10**9)
    with pytest.raises(TimeoutError):
        replay.TopicResetter(admin, new_topic=lambda n: n, sleep=lambda s: None, timeout_s=2, poll_s=0.5).reset(["replay.bikes"])
    assert "replay.bikes" not in admin.topics


def test_reset_times_out_if_deletion_never_finishes():
    admin = FakeAdmin({"replay.bikes"}, lag=10**9)
    with pytest.raises(TimeoutError):
        replay.TopicResetter(admin, new_topic=lambda n: n, sleep=lambda s: None, timeout_s=2, poll_s=0.5).reset(["replay.bikes"])
    assert not any(c[0] == "create" for c in admin.calls)
