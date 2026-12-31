# FuseStream Plan

## Goal

Rework the DataFusion course project into FuseStream, which can join several live data sources owned by different organizations, catch bad records, and repair itself when a source changes its schema.

The demo use case is Boston mobility. It answers one question.

> Which Bluebikes stations are running out of bikes, and is a long wait for the next train or the weather happening at the same time?

The table shows conditions side by side. It does not prove that a long wait caused a shortage, so don't claim that in the UI, README or video.

The deliverable is **one recorded video**. There is no live demo, hosting or deployment.

## How to work on this

1. Build in a new repo and reuse code from the old DataFusion repo. Never edit the old repo. Ask for its path if it isn't given.
2. Do one step at a time. Before each step, say what you will change and wait for approval.
3. After each step, show how to verify it and wait for confirmation before moving on.
4. Do not add features, dependencies or design changes that aren't in this plan. Suggest them and wait.
5. Where this plan says **verify**, check it against the real code or data and don't assume.
6. Keep secrets in `.env` and out of git.

## Environment

1. Windows machine with an RTX 3070 Ti and 8 GB of VRAM.
2. Run Kafka, MongoDB, PostgreSQL and Spark in Docker so nothing depends on a Windows Spark install.
3. The LLM is a local open model and must fit in 8 GB of VRAM.

## The old project

This comes from the August 2025 project report, so **verify** it against the old repo.

1. Streamlit app with six pages covering ingest, process, fuse, target, build pipeline and execute pipeline.
2. PySpark processing with the Kafka connector `spark-sql-kafka-0-10_2.12:3.3.0`.
3. MongoDB database `datafusion` storing sources, rules and pipeline metadata.
4. Rule operations are cast, rename, filter, drop, fill, explode, flatten and save.
5. Fusion supports inner, outer, left and right joins on matching keys only.
6. Outputs are local download, console and PostgreSQL over JDBC.
7. Several pipelines can run at once through Python threads.

## Data sources

| Source | URL | Notes |
|---|---|---|
| Bluebikes feed index | `https://gbfs.lyft.com/gbfs/1.1/bos/gbfs.json` | GBFS version 1.1, `ttl` of 60 seconds |
| Bluebikes status | `https://gbfs.lyft.com/gbfs/1.1/bos/en/station_status.json` | Live |
| Bluebikes stations | `https://gbfs.lyft.com/gbfs/1.1/bos/en/station_information.json` | Static, has coordinates |
| MBTA trip updates | `https://cdn.mbta.com/realtime/TripUpdates.json` | Live, JSON version of GTFS Realtime |
| MBTA static schedule | `https://cdn.mbta.com/MBTA_GTFS.zip` | Static, stops and schedules. **Verify** URL |
| Weather | `https://api.weather.gov/stations/KBOS/observations/latest` | Live. Update rate to be confirmed by the pollers. Works with a generic `User-Agent` (checked in Step 1) |

Read the Bluebikes Data License Agreement before committing any raw data. Keep `data/raw/` in `.gitignore` by default.

## Architecture

```
Bluebikes ─┐
MBTA ──────┼─> pollers ──┬─> raw files ──> replay script ─┐
Weather ───┘             │                                │
                         └────────> Kafka <───────────────┘
                                      │
                               FuseStream (Spark)
                          rules > checks > window join
                                 │             │
                            PostgreSQL     quarantine
                                 │         (MongoDB)
                            Streamlit
```

## Output table

Table name is `station_conditions`, with one row per station per bike snapshot. The key is `station_id` plus `event_time`. Replays write the same columns to `station_conditions_replay`, so replay runs never overwrite live rows.

| Column | Meaning |
|---|---|
| `event_time` | Time of the bike snapshot |
| `station_id`, `station_name`, `lat`, `lon` | Bike station |
| `bikes_available`, `docks_available` | From Bluebikes |
| `nearest_stop`, `stop_distance_m` | From the lookup table |
| `next_train_min_0`, `next_train_min_1` | Minutes until the next predicted train at `nearest_stop`, one column per MBTA `direction_id` (0 and 1) |
| `temp_c` | From weather |
| `precipitation` | `none`, `rain`, `snow` or `mixed`, from weather `presentWeather`, then `textDescription`. Empty if both are missing |

`precipitation` mapping. First drop `presentWeather` items marked as in the vicinity (`inVicinity` true). Use `presentWeather` when at least one item is left. If it is missing, null or empty, use `textDescription`, ignoring conditions described as in the vicinity. Leave `precipitation` empty if both are missing. For example, an empty list with "Light Rain" gives `rain`.

| Value | `presentWeather` weather types | `textDescription` contains |
|---|---|---|
| `rain` | rain, drizzle, freezing rain, freezing drizzle, thunderstorms with rain, hail | Rain, Drizzle, Showers (not Snow Showers), Thunderstorm, Hail |
| `snow` | snow, snow showers, snow grains, snow pellets, ice pellets, ice crystals | Snow, Snow Showers, Snow Grains, Snow Pellets, Ice Pellets, Ice Crystals |
| `mixed` | rain and snow types together | rain and snow words together, such as Rain and Snow |
| `none` | anything else | anything else, such as Cloudy or Fog |

Spark 4.0 changed how timestamps map to PostgreSQL over JDBC. Create the table with an explicit type for `event_time` and don't let the JDBC writer choose it. Use UTC everywhere: in the Spark session time zone, the database and stored values.

---

## Phase 1. Live streams joined into one table

### Step 0. Set up the new repo

1. Read the old repo and list each part as reuse as is, reuse with changes, or leave behind, with a short reason. Wait for approval before copying anything.
2. Recommend whether to stay on Spark 3.3 or move to a newer version. Cover what would break and whether it makes the window join in Step 5 easier. Wait for a decision.
3. Copy only the approved parts, start all services with Docker Compose, and run one old batch pipeline to prove the reused code works.

### Step 1. Sample the feeds

Pull one response from each source and save it in `samples/`. Report the fields, update rate, response size and timestamp format.

Answer these two questions before continuing.

1. Can train delay be calculated by comparing predicted arrival times with the static schedule? If subway trips don't match the schedule reliably, propose using minutes until the next train and wait for a decision.
2. Which field should be the event time for each source? The suggested defaults are feed `last_updated` for bikes, feed or trip timestamp for MBTA, and observation time for weather.

### Step 2. Pollers

Write one small poller per live feed.

1. Publish to Kafka topics `live.bikes`, `live.mbta` and `live.weather`.
2. Append the same messages to compressed files in `data/raw/<source>/<date>/`.
3. Send one message per bike station and one per MBTA trip, since a full MBTA response may exceed Kafka's default message limit.
4. Keep only MBTA rapid transit routes.
5. Leave the nested MBTA structure as it is so FuseStream does the exploding and flattening.
6. Log failed requests and retry. One feed failing must not stop the others.
7. Event time per source: bikes use the feed's `last_updated`. MBTA uses `header.timestamp` for every trip in a pull, and keeps `trip_update.timestamp` in the payload. Weather uses the observation's `timestamp`.
8. MBTA messages also carry `snapshot_size` in the wrapper: the number of distinct rapid transit trip IDs in that pull.

Every message uses this wrapper.

```json
{
  "source": "bikes",
  "event_time": "2027-01-05T13:15:00Z",
  "fetched_at": "2027-01-05T13:15:04Z",
  "payload": {}
}
```

Once this works, leave the pollers running through at least one full weekday to capture both rush hours. Later steps can continue while they run.

### Step 3. Replay script

The script reads the raw files and publishes them to Kafka in `event_time` order.

1. Options are date, start time, end time and speed, such as 30x.
2. Keep the original `event_time` on every message.
3. Publish to separate topics `replay.bikes`, `replay.mbta` and `replay.weather`, with separate Spark checkpoints. Mixing old and live timestamps in one stream would cause valid records to be dropped as late.

### Step 4. Station lookup

A batch job matches each bike station to its nearest rapid transit stop by straight line distance.

1. Leave the stop empty if none is within 800 m. Make that distance configurable.
2. MBTA predictions may use platform IDs, so map each platform to its parent station.

### Step 5. Time window join

Add this as a new fusion type next to the existing joins. The bike snapshot drives the join. Filter out stations where `is_installed` or `is_renting` is 0, and keep every other bike row.

| Joined source | Match | Time rule |
|---|---|---|
| Trains | `nearest_stop` and `direction_id` | Newest full MBTA snapshot at or before the bike snapshot, no more than 5 minutes old |
| Weather | All stations | For `temp_c` and `precipitation` separately, the latest observation from the 2 hours before the snapshot that has a value for that column |

1. Match records on `event_time`, never on arrival time. Arrival and departure times are only used to compute the wait.
2. Leave train or weather columns empty when nothing matches.
3. Never match a record from after the snapshot.
4. Spark 3.3 has limits on chaining stateful streaming operations. **Verify** what the version chosen in Step 0 supports, compare at least two approaches such as time buckets and `foreachBatch`, and get approval before coding. Decided: `foreachBatch` with the join state in PostgreSQL (see Decisions made).
5. Write to PostgreSQL as an upsert on the table key so reruns don't create duplicates.
6. `foreachBatch` must wait for the matching MBTA snapshot before joining a bike snapshot (item 13), so a replay gives the same table every time. This applies to trains only. Weather is not waited for.
7. Within the chosen MBTA snapshot, find the soonest predicted arrival after the bike snapshot's `event_time` for each stop and direction. The wait is that arrival minus the bike snapshot's `event_time`, in minutes, rounded to 0.1 minute.
8. If a stop has no arrival time, such as the first stop of a trip, use its departure time.
9. Skip `CANCELED` trips and skipped stops. Keep `ADDED` trips.
10. Leave a direction's column empty if there is no prediction, including the missing direction at end-of-line stops.
11. If several lines share a stop, use the soonest train in that direction. List this as a known limit.
12. An MBTA snapshot is full when the number of distinct trip IDs with its `header.timestamp` reaches its `snapshot_size`, so duplicate messages don't matter. Skip incomplete snapshots.
13. Join a bike snapshot only after an MBTA snapshot newer than it has arrived. Then use the newest full snapshot at or before the bike snapshot's `event_time`.
14. If the newest bike `event_time` is 5 minutes past a waiting bike snapshot and no newer MBTA snapshot has arrived, write that row with empty waits. Use event time, not clock time, so replay speed doesn't change the result.
15. Revisions. If a record arrives later that a written row should have used, recompute the row and upsert it again. This covers a newer MBTA snapshot after a timeout row (item 14) and a late weather observation. A bike snapshot is settled once both an MBTA snapshot and a weather observation newer than it have arrived, or once the newest bike `event_time` is 2 hours past it. This makes the final table the same at any replay speed and with any micro-batch sizes.
16. Only recompute bike snapshots that the batch's new records can change, and only write rows whose values changed.
17. The join state is kept in PostgreSQL tables, one set for live and one for replay, so it survives a Spark restart. Every state and output write is an upsert, so a batch that runs twice after a crash gives the same tables. A replay run clears its own checkpoint, state and `station_conditions_replay` first.
18. In the UI this is a new "time window" fusion type on the Fuse page, built from datasets prepared with the existing rules (flatten, explode, filter, cast, rename) and two existing column joins with the lookup tables. It also needs these additions:
    1. An "expression" rule that sets a column from a Spark SQL expression. Row level functions only. Every function is checked against an allowed list, `reflect`, `java_method` and `try_reflect` are always blocked, and the expression must be deterministic. The `precipitation` mapping is written as an expression.
    2. A "keep rows with empty lists" option on Explode, so MBTA trips without stops still count toward `snapshot_size`.
    3. A database table source, for the Step 4 lookup tables.
    4. Several streams in one input source.
    5. An upsert option on the JDBC target. It creates the table with explicit column types and the table key.
    6. A live or replay choice on the execute page, which switches between `live.*` and `replay.*` topics with separate checkpoints and state.
19. Build in four parts and stop for approval after each: 5a the additions in item 18, 1 to 4. 5b the join logic with unit tests. 5c the streaming wiring, state tables, upsert target and UI. 5d the replay proof.
20. The replay proof (5d) replays one window three times into a fresh `station_conditions_replay`: at max speed, at 10x (the recording speed), and at max speed with small micro-batches that split MBTA snapshots. All three tables must be identical, and must equal the table from a plain Python reference implementation of these rules, kept in the repo's tests. Measure batch time at 10x and show it keeps up with the replay. Run the proof on data already recorded, then repeat it on the Jan 5 weekday rush hour.
21. Before every upsert (state tables and output), remove duplicate keys within the batch. PostgreSQL rejects an upsert that touches the same row twice in one statement. Part 5c adds a test with the same message twice in one batch.

### Step 6. Dashboard page

Add one Streamlit page showing the latest `station_conditions` rows, sorted by fewest bikes, with a simple map. Show whether the data is live or replayed, and the replay speed. Replayed rows come from `station_conditions_replay`.

### Phase 1 is done when

1. All three live feeds run together and fill `station_conditions`.
2. A replayed rush hour produces the same table each time it runs, at max speed, at 10x and with small micro-batches, and it equals the reference implementation's table.
3. Unit tests on small hand made data cover matching, missing, late and future records in the window join.
4. The batch pipeline from Step 0 still works.

---

## Phase 2. Checks and quarantine

### Step 7. Checks

Each source gets a target schema with a type, description and constraints per field. Start with required, minimum, maximum and allowed values.

Add a check that fails any value that was present before a cast and null after it, so bad optional values aren't hidden.

### Step 8. Quarantine

Failed records go to a MongoDB `quarantine` collection with the original record, source, failed check, rule version and status. Good records continue without waiting.

### Step 9. Rule versions

Every change to a rule set creates a new version. Old versions stay available, and each run records which version it used.

### Phase 2 is done when

1. A bad record is quarantined with a clear reason and the pipeline keeps running.
2. Counts add up for every source, so records in equals passed plus quarantined plus filtered.

---

## Phase 3. LLM written rules and drift repair

The LLM only writes rules. It never processes the full data and is never called while records are being transformed.

### Step 10. New rule operations

Add `dedupe`, with tests. The expression rule from Step 5 already covers the other four planned operations: `trim` with `trim()`, `regex_extract` with `regexp_extract()`, `split_take` with `split(x, ',')[n]`, and `parse_date` with `to_timestamp(x, format)`. `dedupe` compares rows with each other, so an expression can't do it.

### Step 11. Choose the local model

1. Shortlist two or three current open models that fit in 8 GB of VRAM when quantized. Check what is available now and don't rely on memory.
2. Serve them locally with Ollama or something similar, and force the output to match a JSON schema.
3. Test each one on the same small set of rule writing tasks with known answers. Report valid output rate, correct rules and response time, then wait for a decision.

### Step 12. Rule generator

**Input**

1. A few sample rows from the source.
2. The target schema with field descriptions and constraints.
3. The user's instructions in plain language.
4. Two or three correct output rows, optional.
5. The list of allowed operations.

**Output**

1. A list of rules using only the allowed operations.
2. Questions about anything the data can't settle. It must ask and not guess.

**Process**

1. Reject any operation that isn't on the allowed list.
2. Run the rules on the sample and apply the checks.
3. If example output rows were given, the result must match them exactly.
4. Send failures back to the LLM, up to 3 attempts.
5. Show before and after rows in Streamlit. Nothing is saved until the user approves.

A small model may struggle to write a full rule set at once. If it does, propose generating rules one field at a time before trying anything more complex.

Keep the LLM call behind one function so the model can be changed through config.

### Step 13. Drift repair

1. Trigger when more than 20 percent of a source's records fail checks in one batch, with at least 20 records. Make both numbers configurable.
2. Send the LLM the current rules, the target schema, and samples from before and after the change.
3. Show the proposed rule change and its result on quarantined records.
4. After approval, save a new rule version and use it for new records.
5. Reprocess the quarantined records as a batch job and upsert them, since they may be too late for the stream.

### Step 14. Drift scenario for testing and the video

Bluebikes publishes GBFS 1.1, while the current major version is 3.0. Add a replay option that switches records partway through to match two real 3.0 changes.

1. `num_bikes_available` becomes `num_vehicles_available`.
2. Timestamps change from Unix seconds to RFC 3339 text. Apply this to a timestamp inside `payload`, not to the wrapper's `event_time`.

Label this as simulated. Bluebikes has not made this change.

### Phase 3 is done when

1. The generator produces approved, working rules for all three sources.
2. The drift scenario runs from failure to quarantine, proposal, approval and reprocessing.
3. After repair, the final table matches a run of the same data without drift.
4. Results are recorded for the chosen model with the schema alone, with instructions added, and with example rows added. Report the actual numbers, including failures.

---

## Phase 4. Video

Record it from a clean start on one machine.

1. **Live feeds.** Real records arriving in Kafka from all three sources.
2. **Setup.** Sources, rules and the window join in the FuseStream UI.
3. **Replay.** A recorded weekday rush hour with the table and map updating. Show the replay speed on screen.
4. **Drift.** The schema change, quarantine, proposed fix, approval and recovery. Say that the change is simulated.

Parts 1 to 3 can be recorded after Phase 1 if a shorter version is needed sooner.

Update the README with the architecture, how to run it, measured results and known limits. State that it runs on a single machine.

Known limits to include:

1. At stops shared by several lines, the wait is the soonest train in that direction across all lines.
2. Weather observations arrive up to about 25 minutes late, so a live row may show the previous observation for up to about 25 minutes before it is corrected.
3. Bike stations are matched to train stops by straight line distance (800 m by default), so the real walk can be longer, for example around a river or a highway.
4. `temp_c` and `precipitation` can come from different weather observations, because each uses the latest observation that has a value for it. NWS sometimes publishes an observation without a temperature.

Measured results to include (Step 5c, Dec 31 data, 60 minutes from 07:30 to 08:30 Boston time, 576 stations, one machine):

| Replay speed | Bike snapshot arrives every | Time per batch | Bike snapshots per batch | Drain after the replay ends |
|---|---|---|---|---|
| 10x | 6 s | median 5.4 s (3.0 to 8.4 s) | 1 | 3.1 s |
| 30x | 2 s | 5.2 to 6.0 s after warm-up | 3 | 5.8 s |

1. Most of the time is fixed overhead per batch: about 3.5 s of join time even for one bike snapshot, and about 2 s for a batch with no bike rows. Larger batches add little, so 30x keeps up only by grouping about 3 snapshots per batch.
2. Time per batch stayed flat while the pending state grew from about 1,700 to 20,736 rows.
3. The video is recorded at 10x, where each snapshot is written about 5 to 6 s after it arrives, before the next one.

Replay proof to include (Step 5d, Dec 31 data, 10 minutes from 08:00 to 08:10 Boston time, 9,996 messages, compared with the Python reference by `datafusion/scripts/ref_compare.py`):

| Run | Batches | Rows | Only in table | Only in reference | Value differences |
|---|---|---|---|---|---|
| Max speed | 1 | 5,760 | 0 | 0 | 0 |
| 10x, from the UI pipeline | – | 5,760 | 0 | 0 | 0 |
| Max speed, at most 100 messages per batch | 100 | 5,760 | 0 | 0 | 0 |

1. With small batches every batch held at most 40 MBTA messages, while each MBTA snapshot has 114 to 120 trips, so every snapshot was split across batches.
2. Drain after the replay ends: 23.7 s at max speed in one batch, 385 s with 100 small batches.
3. The max speed runs used `datafusion/scripts/bench_window_join.py`, which runs the same join code with the rules written in code, because the UI can't set the batch size.
4. The Jan 5 weekday rush hour proof is still to be run.

---

## Not in this plan

These are possible later and should not be built now.

1. Packaging as a pip library that takes a DataFrame and returns one.
2. A pandas engine that is chosen automatically for small data. All demo sources are streams, so they use Spark.
3. A second city's bike feed.
4. A model that predicts which stations will run empty.
5. Integration with Ask & Add.
6. Sharing rules between model training and serving.
7. Cloud deployment.

## Decisions made

1. New repo that reuses code from the old one.
2. A local open model writes the rules in Phase 3.
3. The pandas engine and pip packaging wait until after the video.
4. Spark 4.1.4, using the official `spark:4.1.4-scala2.13-java17-python3-ubuntu` image. ANSI mode is off for now.
5. Train wait replaces train delay. In Step 1, 166 of 174 subway trip IDs matched the schedule, but predicted times often didn't (Green-E: 30–40% off by more than 10 minutes). So `next_train_min_0` and `next_train_min_1` come from live predictions only.
6. `precipitation` (`none`, `rain`, `snow`, `mixed`) replaces `is_raining`.
7. The station lookup default is 800 m, not 500 m. In the Step 4 samples, 373 of 586 installed stations had a rapid transit stop within 800 m, against 267 within 500 m.
8. The window join uses `foreachBatch` with its state in PostgreSQL. Spark 4.1 streaming joins return every row in a time range, can't pick the newest full snapshot, and may drop data beyond the watermark depending on batch boundaries, so they can't give the same table at every replay speed. Rows are revised when late records arrive (Step 5, item 15).
9. The expression rule replaces `trim`, `regex_extract`, `split_take` and `parse_date`. Step 10 only adds `dedupe`.
10. Weather is matched per column: `temp_c` and `precipitation` each use the latest observation within 2 hours that has a value for that column. In the Step 5c replay, the latest observation before 08:00 on Dec 31 had no temperature.
11. The replay is recorded at 10x. 30x keeps up only by grouping about 3 bike snapshots per batch. No further speed work and no PostgreSQL rewrite of the join.
