"""5d: reference table from the replayed messages, compared with PostgreSQL tables.

The reference is built from exactly the messages the replay sends, prepared with the
same rules as bench_window_join.py, then joined by tests/window_join_reference.py.

1. Dump the replayed messages (same window as the replay) as JSON lines:
    docker compose run --rm -T --entrypoint python replay -c "import json; \
from replay import parse_window, select_messages; \
s, e = parse_window('2026-12-31', '08:00', '08:10'); \
[print(json.dumps(m)) for m in select_messages('/data/raw', s, e)[0]]" > msgs.jsonl
2. docker cp msgs.jsonl datafusion-app:/tmp/msgs.jsonl
3. In the app container (/app):
    python3 scripts/ref_compare.py /tmp/msgs.jsonl station_conditions_replay [table ...]
"""
import json
import os
import sys

APP = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, APP)
sys.path.insert(0, os.path.join(APP, "scripts"))
sys.path.insert(0, os.path.join(APP, "tests"))

from bench_window_join import TOPICS, Prep, session  # noqa: E402
from pipeline_utils import PipelineUtils  # noqa: E402
from window_join import WindowJoinConfig  # noqa: E402
from window_join_reference import reference_table  # noqa: E402

COLS = list(WindowJoinConfig().driver_columns) + ["next_train_min_0", "next_train_min_1", "temp_c", "precipitation"]

spark = session()
url, user, pw = PipelineUtils.project_jdbc()
prep = Prep(spark, url, user, pw)
with open(sys.argv[1]) as f:
    rows = [(TOPICS[json.loads(l)["source"]], bytearray(l.strip().encode())) for l in f if l.strip()]
df = spark.createDataFrame(rows, "topic string, value binary").cache()
recs = lambda d: [r.asDict() for r in d.collect()]
bikes, trains, weather = recs(prep.bikes(df)), recs(prep.trains(df)), recs(prep.weather(df))
ref = reference_table(bikes, trains, weather)
ref = {k: tuple(v[c] for c in COLS) for k, v in ref.items()}
print(f"reference rows {len(ref)}")

for table in sys.argv[2:]:
    got = (spark.read.format("jdbc").option("url", url).option("user", user).option("password", pw)
           .option("driver", "org.postgresql.Driver").option("dbtable", table).load().select(*COLS).collect())
    got = {(r["station_id"], r["event_time"]): tuple(r) for r in got}
    only_got = got.keys() - ref.keys()
    only_ref = ref.keys() - got.keys()
    diff = [k for k in got.keys() & ref.keys() if got[k] != ref[k]]
    print(f"{table}: rows {len(got)}, only in table {len(only_got)}, only in reference {len(only_ref)}, "
          f"value differences {len(diff)}")
    for k in sorted(diff)[:5]:
        print("  ", k, [(c, a, b) for c, a, b in zip(COLS, got[k], ref[k]) if a != b])
spark.stop()
