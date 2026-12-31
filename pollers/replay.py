"""Replay raw feed files to replay.* topics in event_time order (plan Step 3).

    docker compose run --rm replay --date 2027-01-05 --start 07:00 --end 10:00 --speed 30

Times are Boston local time. Each run:
  1. reads every message with event_time in [start, end), plus a lead-in
     (weather from 2 h before start, MBTA from 5 min before start) and a tail
     (MBTA up to 2 min after end, so Step 5 can write the last bike rows),
  2. drops exact repeats (same source, event_time and key; a restarted poller may
     resend its last snapshot) and orders by event_time, then weather, MBTA, bikes,
     then file order, so the same input always gives the same sequence,
  3. deletes and recreates replay.bikes / replay.mbta / replay.weather (never live.*),
  4. publishes the lead-in at once, then the rest paced by event_time / speed,
  5. records the run in MongoDB collection replay_runs.
Messages are published exactly as recorded: same wrapper, event_time, keys and payload.
"""

import argparse
import glob
import gzip
import json
import os
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from common import Publisher, env, log, now_iso, setup_logging, utc_iso

SOURCES = ("weather", "mbta", "bikes")  # tie-break order for equal event_time
RANK = {s: i for i, s in enumerate(SOURCES)}
LEAD_IN = {"weather": timedelta(hours=2), "mbta": timedelta(minutes=5), "bikes": timedelta(0)}
TAIL = {"weather": timedelta(0), "mbta": timedelta(minutes=2), "bikes": timedelta(0)}
REPLAY_PREFIX = "replay."
REPLAY_TOPICS = {s: REPLAY_PREFIX + s for s in SOURCES}


# ---------- window and file selection ----------

def parse_window(date, start, end, tz="America/New_York"):
    """Local date + HH:MM times -> (start_utc, end_utc) aware datetimes; end must be after start."""
    zone = ZoneInfo(tz)
    day = datetime.strptime(date, "%Y-%m-%d")
    s = datetime.combine(day.date(), datetime.strptime(start, "%H:%M").time(), zone)
    e = datetime.combine(day.date(), datetime.strptime(end, "%H:%M").time(), zone)
    if e <= s:
        raise ValueError(f"end {end} must be after start {start} on the same local date")
    return s.astimezone(timezone.utc), e.astimezone(timezone.utc)


def source_ranges(start_utc, end_utc):
    """{source: (from, to)}: messages with from <= event_time < to are replayed."""
    return {s: (start_utc - LEAD_IN[s], end_utc + TAIL[s]) for s in SOURCES}


def hourly_files(root, source, frm, to):
    """Raw files that can hold event times in [frm, to): one per UTC hour."""
    hour = frm.replace(minute=0, second=0, microsecond=0)
    paths = []
    while hour < to:
        p = os.path.join(root, source, hour.strftime("%Y-%m-%d"), hour.strftime("%H") + ".jsonl.gz")
        if os.path.exists(p):
            paths.append(p)
        hour += timedelta(hours=1)
    return paths


def message_key(msg):
    p = msg["payload"]
    if msg["source"] == "bikes":
        return p["station_id"]
    if msg["source"] == "mbta":
        return p["trip_update"]["trip"]["trip_id"]
    return p.get("properties", {}).get("stationId") or "KBOS"


def parse_utc(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def select_messages(root, start_utc, end_utc):
    """-> (ordered list of messages, stats). Deterministic for the same files."""
    picked, seen, stats = [], set(), {"duplicates_dropped": 0, "counts": {}}
    for source, (frm, to) in source_ranges(start_utc, end_utc).items():
        counts = {"lead_in": 0, "window": 0, "tail": 0}
        seq = 0
        for path in hourly_files(root, source, frm, to):
            with gzip.open(path, "rt") as f:
                for line in f:
                    if not line.strip():
                        continue
                    msg = json.loads(line)
                    et = parse_utc(msg["event_time"])
                    if not (frm <= et < to):
                        continue
                    ident = (source, msg["event_time"], message_key(msg))
                    if ident in seen:
                        stats["duplicates_dropped"] += 1
                        continue
                    seen.add(ident)
                    part = "lead_in" if et < start_utc else ("tail" if et >= end_utc else "window")
                    counts[part] += 1
                    picked.append((msg["event_time"], RANK[source], seq, msg))
                    seq += 1
        stats["counts"][source] = counts
    picked.sort(key=lambda t: t[:3])
    return [t[3] for t in picked], stats


# ---------- pacing ----------

def schedule(messages, start_utc, speed):
    """Group messages by event_time -> [(offset_seconds, [messages])].
    Lead-in groups (event_time < start) get offset 0 and go out at once. Later groups are
    offset by (event_time - first paced event_time) / speed. speed None means as fast as possible."""
    groups = []
    for msg in messages:
        if groups and groups[-1][0] == msg["event_time"]:
            groups[-1][1].append(msg)
        else:
            groups.append((msg["event_time"], [msg]))
    first_paced = next((parse_utc(et) for et, _ in groups if parse_utc(et) >= start_utc), None)
    plan = []
    for et, msgs in groups:
        t = parse_utc(et)
        if speed is None or first_paced is None or t < start_utc:
            offset = 0.0
        else:
            offset = (t - first_paced).total_seconds() / speed
        plan.append((offset, msgs))
    return plan


# ---------- topic reset (replay.* only) ----------

def check_replay_topic(name):
    if not name.startswith(REPLAY_PREFIX) or name == REPLAY_PREFIX:
        raise ValueError(f"refusing to touch non-replay topic {name!r}")
    return name


class TopicResetter:
    """Deletes and recreates replay topics, waiting until deletion has finished."""

    def __init__(self, admin, new_topic=None, sleep=time.sleep, timeout_s=60, poll_s=0.5):
        self.admin = admin
        self.new_topic = new_topic
        self.sleep = sleep
        self.timeout_s = timeout_s
        self.poll_s = poll_s

    def _existing(self):
        return set(self.admin.list_topics(timeout=10).topics)

    def _wait(self, names, present):
        waited = 0.0
        while True:
            existing = self._existing()
            if all((n in existing) == present for n in names):
                return
            if waited >= self.timeout_s:
                raise TimeoutError(f"topics {sorted(names)} still {'missing' if present else 'present'} after {self.timeout_s}s")
            self.sleep(self.poll_s)
            waited += self.poll_s

    def reset(self, names):
        names = [check_replay_topic(n) for n in names]  # check all before deleting any
        to_delete = [n for n in names if n in self._existing()]
        if to_delete:
            for _, fut in self.admin.delete_topics(to_delete).items():
                fut.result()
            self._wait(to_delete, present=False)
            log.info("deleted %s", to_delete)
        self._create(names)
        self._wait(names, present=True)
        log.info("created %s", names)

    def _create(self, names):
        """Kafka drops a deleted topic from its metadata before the broker finishes deleting it,
        so a create can still fail with 'marked for deletion'. Retry those until the timeout."""
        remaining, waited = list(names), 0.0
        while True:
            retry = []
            for name, fut in self.admin.create_topics([self.new_topic(n) for n in remaining]).items():
                try:
                    fut.result()
                except Exception as e:
                    if "marked for deletion" not in str(e):
                        raise
                    retry.append(name)
            if not retry:
                return
            if waited >= self.timeout_s:
                raise TimeoutError(f"topics {sorted(retry)} still marked for deletion after {self.timeout_s}s")
            self.sleep(self.poll_s)
            waited += self.poll_s
            remaining = retry


def kafka_resetter(bootstrap):
    from confluent_kafka.admin import AdminClient, NewTopic

    return TopicResetter(
        AdminClient({"bootstrap.servers": bootstrap}),
        new_topic=lambda n: NewTopic(n, num_partitions=1, replication_factor=1),
    )


# ---------- run record ----------

def runs_collection():
    from pymongo import MongoClient

    return MongoClient(env("MONGO_URI", "") + "/?authSource=admin")["datafusion"]["replay_runs"]


# ---------- main ----------

def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--date", required=True, help="local date, YYYY-MM-DD")
    ap.add_argument("--start", required=True, help="local start time, HH:MM")
    ap.add_argument("--end", required=True, help="local end time, HH:MM (exclusive)")
    ap.add_argument("--speed", required=True, help="e.g. 30 for 30x, or max")
    ap.add_argument("--tz", default="America/New_York")
    args = ap.parse_args(argv)
    setup_logging("replay")

    speed = None if args.speed == "max" else float(args.speed)
    if speed is not None and speed <= 0:
        ap.error("--speed must be positive or max")
    start_utc, end_utc = parse_window(args.date, args.start, args.end, args.tz)
    messages, stats = select_messages(env("RAW_ROOT", "/data/raw"), start_utc, end_utc)
    if not messages:
        log.error("no recorded messages for %s to %s", utc_iso(start_utc), utc_iso(end_utc))
        return 1
    plan = schedule(messages, start_utc, speed)
    log.info("window %s to %s UTC: %d messages in %d groups, counts %s, duplicates dropped %d",
             utc_iso(start_utc), utc_iso(end_utc), len(messages), len(plan), stats["counts"], stats["duplicates_dropped"])

    bootstrap = env("KAFKA_BOOTSTRAP", "rk-kafka:29093")
    kafka_resetter(bootstrap).reset(list(REPLAY_TOPICS.values()))

    runs = runs_collection()
    run_id = str(uuid.uuid4())
    runs.insert_one({
        "run_id": run_id, "status": "running", "started_at": now_iso(),
        "date": args.date, "start_local": args.start, "end_local": args.end, "tz": args.tz,
        "speed": args.speed, "window_utc": {"start": utc_iso(start_utc), "end": utc_iso(end_utc)},
        "topics": REPLAY_TOPICS, "counts": stats["counts"],
        "duplicates_dropped": stats["duplicates_dropped"], "messages": len(messages),
    })

    pub = Publisher(bootstrap, REPLAY_TOPICS["bikes"])
    t0 = time.monotonic()
    try:
        for i, (offset, msgs) in enumerate(plan):
            wait = offset - (time.monotonic() - t0)
            if wait > 0:
                time.sleep(wait)
            by_topic = {}
            for m in msgs:
                by_topic.setdefault(REPLAY_TOPICS[m["source"]], []).append((message_key(m), m))
            for topic, items in by_topic.items():
                pending = pub.publish(items, topic=topic)
                if pending:
                    raise RuntimeError(f"{pending} messages not delivered to {topic}")
            if i % 50 == 0:
                log.info("group %d/%d event_time=%s", i + 1, len(plan), msgs[0]["event_time"])
    except Exception as e:
        runs.update_one({"run_id": run_id}, {"$set": {"status": "failed", "error": str(e), "finished_at": now_iso()}})
        raise
    elapsed = round(time.monotonic() - t0, 1)
    runs.update_one({"run_id": run_id}, {"$set": {"status": "finished", "finished_at": now_iso(), "elapsed_s": elapsed}})
    log.info("run %s finished: %d messages in %.1f s", run_id, len(messages), elapsed)
    return 0


if __name__ == "__main__":
    sys.exit(main())
