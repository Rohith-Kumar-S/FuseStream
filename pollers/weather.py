"""NWS KBOS latest observation poller: one message per new observation to live.weather."""

from common import ChangeGate, Publisher, RawWriter, env, fetch_json, log, now_iso, run_poller, setup_logging, utc_iso, wrap

SOURCE = "weather"
URL = env("WEATHER_URL", "https://api.weather.gov/stations/KBOS/observations/latest")


def feed_stamp(feed):
    return feed["properties"]["timestamp"]


def build_messages(feed, fetched_at):
    """-> (event_time, [(station_id, message)]). Event time is the observation timestamp.
    The payload is the full response, left as it is."""
    props = feed["properties"]
    event_time = utc_iso(props["timestamp"])
    key = props.get("stationId") or "KBOS"
    return event_time, [(key, wrap(SOURCE, event_time, fetched_at, feed))]


def main():
    setup_logging(SOURCE)
    pub = Publisher(env("KAFKA_BOOTSTRAP", "rk-kafka:29093"), env("WEATHER_TOPIC", "live.weather"))
    pub.ensure_topic()
    raw = RawWriter(env("RAW_ROOT", "/data/raw"))
    gate = ChangeGate()
    ua = env("USER_AGENT", "datafusion-course-project")

    def poll_once():
        feed = fetch_json(URL, ua)
        fetched_at = now_iso()
        if not gate.is_new(feed_stamp(feed)):
            log.debug("unchanged observation timestamp=%s, skipped", feed_stamp(feed))
            return
        event_time, items = build_messages(feed, fetched_at)
        path = raw.write(SOURCE, event_time, [m for _, m in items])
        pending = pub.publish(items)
        log.info("event_time=%s observations=%d raw=%s undelivered=%d", event_time, len(items), path, pending)

    run_poller(SOURCE, float(env("WEATHER_INTERVAL_S", "300")), poll_once)


if __name__ == "__main__":
    main()
