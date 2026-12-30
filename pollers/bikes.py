"""Bluebikes station_status poller: one message per station to live.bikes."""

from common import ChangeGate, Publisher, RawWriter, env, fetch_json, log, now_iso, run_poller, setup_logging, utc_iso, wrap

SOURCE = "bikes"
URL = env("BIKES_URL", "https://gbfs.lyft.com/gbfs/1.1/bos/en/station_status.json")


def feed_stamp(feed):
    return feed["last_updated"]


def build_messages(feed, fetched_at):
    """-> (event_time, [(station_id, message)]). Event time is the feed's last_updated."""
    event_time = utc_iso(feed["last_updated"])
    items = [
        (s["station_id"], wrap(SOURCE, event_time, fetched_at, s))
        for s in feed["data"]["stations"]
    ]
    return event_time, items


def main():
    setup_logging(SOURCE)
    pub = Publisher(env("KAFKA_BOOTSTRAP", "rk-kafka:29093"), env("BIKES_TOPIC", "live.bikes"))
    pub.ensure_topic()
    raw = RawWriter(env("RAW_ROOT", "/data/raw"))
    gate = ChangeGate()
    ua = env("USER_AGENT", "datafusion-course-project")

    def poll_once():
        feed = fetch_json(URL, ua)
        fetched_at = now_iso()
        if not gate.is_new(feed_stamp(feed)):
            log.debug("unchanged last_updated=%s, skipped", feed_stamp(feed))
            return
        event_time, items = build_messages(feed, fetched_at)
        path = raw.write(SOURCE, event_time, [m for _, m in items])
        pending = pub.publish(items)
        log.info("event_time=%s stations=%d raw=%s undelivered=%d", event_time, len(items), path, pending)

    run_poller(SOURCE, float(env("BIKES_INTERVAL_S", "60")), poll_once)


if __name__ == "__main__":
    main()
