"""Show the last saved message per source, to notice a poller that stopped.

    docker compose run --rm --no-deps poller-bikes python status.py

Reads the newest raw file for each source. Exits 1 if any source is stale.
"""

import glob
import gzip
import json
import os
import sys
from datetime import datetime, timezone

RAW = os.environ.get("RAW_ROOT", "/data/raw")
# Minutes without a new saved message before a source counts as stale.
# Weather's update rate isn't confirmed yet; observations can arrive ~25 min late.
STALE_AFTER_MIN = {"bikes": 5, "mbta": 5, "weather": 90}


def last_message(source):
    files = sorted(glob.glob(os.path.join(RAW, source, "*", "*.jsonl.gz")))
    for path in reversed(files):
        last = None
        with gzip.open(path, "rt") as f:
            for line in f:
                if line.strip():
                    last = line
        if last:
            return path, json.loads(last)
    return None, None


def main():
    now = datetime.now(timezone.utc)
    print(f"now (UTC): {now:%Y-%m-%d %H:%M:%S}")
    print(f"{'source':8s} {'last event_time':22s} {'last fetched_at':22s} {'age':>8s}  status")
    stale = False
    for source, limit in STALE_AFTER_MIN.items():
        path, msg = last_message(source)
        if msg is None:
            print(f"{source:8s} {'-':22s} {'-':22s} {'-':>8s}  NO DATA")
            stale = True
            continue
        fetched = datetime.fromisoformat(msg["fetched_at"].replace("Z", "+00:00"))
        age = (now - fetched).total_seconds() / 60
        ok = age <= limit
        stale |= not ok
        print(f"{source:8s} {msg['event_time']:22s} {msg['fetched_at']:22s} {age:6.1f} m  {'OK' if ok else f'STALE (> {limit} min)'}")
    sys.exit(1 if stale else 0)


if __name__ == "__main__":
    main()
