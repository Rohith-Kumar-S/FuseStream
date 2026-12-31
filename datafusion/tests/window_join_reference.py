"""Plain Python reference for the time window join (plan Step 5).

It sees every record at once and computes the final table directly from the
rules, with no state, batches or revisions. The Spark step function must end up
with the same table however the records are split into batches.

Records are dicts with naive UTC datetimes, using the same column names as the
Spark test inputs.
"""

from datetime import timedelta
from decimal import ROUND_HALF_UP, Decimal

AGE = timedelta(minutes=5)
TIMEOUT = timedelta(minutes=5)
LOOKBACK = timedelta(hours=2)
SKIP_TRIP = {"CANCELED"}
SKIP_STOP = {"SKIPPED"}


def _round1(x):
    """Half up on the shortest decimal form of the double, as Spark's round() does."""
    return float(Decimal(repr(x)).quantize(Decimal("0.1"), rounding=ROUND_HALF_UP))


def reference_table(bikes, trains, weather, directions=(0, 1)):
    # full snapshots: distinct trip IDs reach snapshot_size
    trips, sizes = {}, {}
    for r in trains:
        trips.setdefault(r["event_time"], set()).add(r["trip_id"])
        sizes[r["event_time"]] = r["snapshot_size"]
    full = sorted(s for s in trips if len(trips[s]) >= sizes[s])
    max_mbta = max(trips) if trips else None

    usable = [r for r in trains
              if r.get("trip_schedule_relationship") not in SKIP_TRIP
              and r.get("stop_schedule_relationship") not in SKIP_STOP
              and r.get("stop_id") and r.get("parent_stop_id") and r.get("direction_id") is not None
              and (r.get("arrival_time") or r.get("departure_time"))]

    max_bike = max(b["event_time"] for b in bikes) if bikes else None
    seen, table = set(), {}
    for b in bikes:
        t = b["event_time"]
        key = (b["station_id"], t)
        if key in seen:
            continue
        seen.add(key)
        mbta_ready = max_mbta is not None and max_mbta > t
        timed_out = max_bike >= t + TIMEOUT
        if not (mbta_ready or timed_out):
            continue  # still waiting
        row = dict(b)
        snap = max((s for s in full if t - AGE <= s <= t), default=None) if mbta_ready else None
        for d in directions:
            times = [(r.get("arrival_time") or r["departure_time"]) for r in usable
                     if snap is not None and r["event_time"] == snap
                     and r["parent_stop_id"] == b["nearest_stop"] and r["direction_id"] == d]
            times = [x for x in times if x > t]
            row[f"next_train_min_{d}"] = (
                _round1((min(times) - t).total_seconds() / 60.0) if times else None)
        for col in ("temp_c", "precipitation"):
            # each column: the latest observation in the window that has a value for it
            obs = max((w for w in weather if t - LOOKBACK <= w["event_time"] <= t and w[col] is not None),
                      key=lambda w: w["event_time"], default=None)
            row[col] = obs[col] if obs else None
        table[key] = row
    return table
