"""Shared pieces for the live feed pollers: HTTP with retries, the message
wrapper, raw file archive, Kafka publishing and the poll loop."""

import gzip
import json
import logging
import os
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

log = logging.getLogger("pollers")


def env(name, default):
    return os.environ.get(name, default)


def setup_logging(name):
    logging.basicConfig(
        level=env("LOG_LEVEL", "INFO"),
        format=f"%(asctime)s %(levelname)s [{name}] %(message)s",
    )


# ---------- time ----------

def utc_iso(value):
    """Epoch seconds, an aware datetime or RFC 3339 text -> 'YYYY-MM-DDTHH:MM:SSZ' in UTC."""
    if isinstance(value, (int, float)):
        dt = datetime.fromtimestamp(value, timezone.utc)
    elif isinstance(value, str):
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            raise ValueError(f"timestamp without time zone: {value!r}")
    elif isinstance(value, datetime):
        dt = value
    else:
        raise TypeError(f"unsupported timestamp: {value!r}")
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def now_iso():
    return utc_iso(datetime.now(timezone.utc))


# ---------- message wrapper ----------

def wrap(source, event_time, fetched_at, payload, **extra):
    """The plan's wrapper. `extra` holds per-source wrapper fields (MBTA: snapshot_size)."""
    msg = {"source": source, "event_time": event_time, "fetched_at": fetched_at}
    msg.update(extra)
    msg["payload"] = payload
    return msg


# ---------- HTTP ----------

class FetchError(Exception):
    pass


def fetch_json(url, user_agent, timeout=10, tries=3, backoff=2.0, sleep=time.sleep):
    """GET a JSON document. Retries with exponential backoff, then raises FetchError."""
    req = urllib.request.Request(url, headers={"User-Agent": user_agent, "Accept": "application/json, application/geo+json"})
    last = None
    for attempt in range(1, tries + 1):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read())
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, OSError) as e:
            last = e
            log.warning("fetch failed (attempt %d/%d) %s: %s", attempt, tries, url, e)
            if attempt < tries:
                sleep(backoff ** (attempt - 1))
    raise FetchError(f"{url}: {last}")


# ---------- raw archive ----------

class RawWriter:
    """Appends messages to data/raw/<source>/<YYYY-MM-DD>/<HH>.jsonl.gz, dated by UTC event_time.
    Each call appends one gzip member, so a file stays readable if the poller stops mid-hour."""

    def __init__(self, root):
        self.root = root

    def path_for(self, source, event_time):
        date, hour = event_time[:10], event_time[11:13]
        return os.path.join(self.root, source, date, f"{hour}.jsonl.gz")

    def write(self, source, event_time, messages):
        path = self.path_for(source, event_time)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        data = "".join(json.dumps(m, separators=(",", ":")) + "\n" for m in messages)
        with gzip.open(path, "ab") as f:
            f.write(data.encode("utf-8"))
        return path


# ---------- Kafka ----------

class Publisher:
    def __init__(self, bootstrap, topic):
        from confluent_kafka import Producer  # imported here so unit tests don't need a broker

        self.topic = topic
        self.bootstrap = bootstrap
        self.producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 50, "compression.type": "gzip"})
        self.failed = 0

    def ensure_topic(self):
        """Create the topic with one partition (keeps order for replay) if it doesn't exist."""
        from confluent_kafka.admin import AdminClient, NewTopic

        admin = AdminClient({"bootstrap.servers": self.bootstrap})
        try:
            if self.topic in admin.list_topics(timeout=10).topics:
                return
            for _, fut in admin.create_topics([NewTopic(self.topic, num_partitions=1, replication_factor=1)]).items():
                fut.result()
            log.info("created topic %s", self.topic)
        except Exception as e:  # topic may have been created meanwhile, or Kafka is down
            log.warning("could not ensure topic %s: %s", self.topic, e)

    def _on_delivery(self, err, _msg):
        if err is not None:
            self.failed += 1
            log.error("delivery failed: %s", err)

    def publish(self, items, flush_timeout=30, topic=None):
        """items: iterable of (key, message dict). Returns the number not yet delivered after flush.
        `topic` overrides the default topic (the replay script sends to three topics)."""
        for key, msg in items:
            self.producer.produce(
                topic or self.topic,
                key=str(key).encode("utf-8"),
                value=json.dumps(msg, separators=(",", ":")).encode("utf-8"),
                on_delivery=self._on_delivery,
            )
            self.producer.poll(0)
        return self.producer.flush(flush_timeout)


# ---------- loop ----------

class ChangeGate:
    """Publish only when the feed's own timestamp changes. Kept in memory, so after a restart
    the last snapshot may be sent again; downstream counts distinct keys, so that's harmless."""

    def __init__(self):
        self.last = None

    def is_new(self, stamp):
        if stamp == self.last:
            return False
        self.last = stamp
        return True


def run_poller(name, interval, poll_once, sleep=time.sleep, clock=time.monotonic, max_cycles=None):
    """Call poll_once every `interval` seconds. Any error is logged and the loop continues."""
    cycles = 0
    while max_cycles is None or cycles < max_cycles:
        started = clock()
        try:
            poll_once()
        except FetchError as e:
            log.error("giving up this cycle: %s", e)
        except Exception:
            log.exception("poll failed")
        cycles += 1
        sleep(max(0.0, interval - (clock() - started)))
