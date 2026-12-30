"""MBTA TripUpdates poller: one message per rapid transit trip to live.mbta.
The nested trip structure is left as it is; DataFusion explodes and flattens it."""

from common import ChangeGate, Publisher, RawWriter, env, fetch_json, log, now_iso, run_poller, setup_logging, utc_iso, wrap

SOURCE = "mbta"
URL = env("MBTA_URL", "https://cdn.mbta.com/realtime/TripUpdates.json")
RAPID_ROUTES = {"Red", "Orange", "Blue", "Green-B", "Green-C", "Green-D", "Green-E", "Mattapan"}


def feed_stamp(feed):
    return feed["header"]["timestamp"]


def build_messages(feed, fetched_at):
    """-> (event_time, [(trip_id, message)]).

    Event time is header.timestamp for every trip in the pull. snapshot_size is the number
    of distinct rapid transit trip IDs, so it matches what a consumer counts after dropping
    duplicates. If the feed lists a trip twice, only its last entity is sent.
    """
    event_time = utc_iso(int(feed["header"]["timestamp"]))
    by_trip = {}
    for entity in feed.get("entity", []):
        tu = entity.get("trip_update")
        if not tu or tu.get("trip", {}).get("route_id") not in RAPID_ROUTES:
            continue
        by_trip[tu["trip"]["trip_id"]] = entity
    size = len(by_trip)
    items = [
        (trip_id, wrap(SOURCE, event_time, fetched_at, entity, snapshot_size=size))
        for trip_id, entity in by_trip.items()
    ]
    return event_time, items


def snapshot_counts(messages):
    """How a consumer decides a snapshot is full (plan Step 5, item 12):
    {event_time: (distinct trip IDs received, snapshot_size, is_full)}."""
    seen, sizes = {}, {}
    for m in messages:
        et = m["event_time"]
        seen.setdefault(et, set()).add(m["payload"]["trip_update"]["trip"]["trip_id"])
        sizes[et] = m["snapshot_size"]
    return {et: (len(ids), sizes[et], len(ids) >= sizes[et]) for et, ids in seen.items()}


def main():
    setup_logging(SOURCE)
    pub = Publisher(env("KAFKA_BOOTSTRAP", "rk-kafka:29093"), env("MBTA_TOPIC", "live.mbta"))
    pub.ensure_topic()
    raw = RawWriter(env("RAW_ROOT", "/data/raw"))
    gate = ChangeGate()
    ua = env("USER_AGENT", "datafusion-course-project")

    def poll_once():
        feed = fetch_json(URL, ua)
        fetched_at = now_iso()
        if not gate.is_new(feed_stamp(feed)):
            log.debug("unchanged header.timestamp=%s, skipped", feed_stamp(feed))
            return
        event_time, items = build_messages(feed, fetched_at)
        path = raw.write(SOURCE, event_time, [m for _, m in items])
        pending = pub.publish(items)
        log.info("event_time=%s trips=%d raw=%s undelivered=%d", event_time, len(items), path, pending)

    run_poller(SOURCE, float(env("MBTA_INTERVAL_S", "30")), poll_once)


if __name__ == "__main__":
    main()
