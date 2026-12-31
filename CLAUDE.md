Follow the plan in @DATAFUSION_PLAN.md. Do one step at a time and wait for my approval before each one.
The old repo is at ../datafusion-old. Read it for reference and never edit it.

## Working rules (save tokens)

1. Run only the tests for files you changed. Run the full suite once, before the final commit of each part.
2. Keep reports under 15 lines: what changed, pass or fail, and what you need from me.
3. One screenshot per page for browser checks (headless Chromium in Docker, not the Chrome extension).

## Progress

Branch `step-0-setup`. Long poller run started 2026-12-30 23:34 UTC, planned through Tue 2027-01-05.

Done: Steps 0–4, 5a, 5b, 5c (time window fusion, upsert target, live/replay execute, JDBC login from `.env`), 5d on recorded data (Dec 31 08:00–08:10: max speed, 10x UI and small batches all equal the reference, 0 differences; results in the plan), 6 (Station Dashboard page; `check_pipe` running live into `station_conditions` since 2026-12-31 20:58 UTC, one snapshot of 583 rows a minute).

Next: 5d on the Jan 5 rush hour (after the poller run ends). Check each run with `datafusion/scripts/ref_compare.py` (steps in its docstring). Use `scripts/bench_window_join.py --max-offsets 100` for the small batch run, since the UI can't set the batch size.

Decisions not in the plan:
- JDBC targets always write to the project PostgreSQL database (login from `.env`). The old Step 0 targets `sales_target_test`, `sales_target_new` and `sales_only` still hold a stored password in MongoDB.
- In replay mode every JDBC target writes to `<table>_replay`, not only the time window one.
- A replay pipeline waits for a run in MongoDB `replay_runs` (started after Execute, or running and under 2 h old).
- Keep the MongoDB `check_*` objects (`check_mobility`, `check_rules`, `check_fusion`, `check_target`, `check_pipe`): a working copy of the full pipeline.
- Live mode starts fresh on every Execute: live.bikes and live.mbta from the last 10 minutes, live.weather from the last 2 hours (Kafka record time). It clears the live checkpoints and join state first and keeps the rows in `station_conditions`. Other topics still start at the earliest offset. The first snapshot of a live run has empty waits (no earlier MBTA snapshot was read).
- Dashboard: weather is in the summary line, not table columns. Direction names come from the `stop_directions` table that the Step 4 lookup job writes. Open pages from the app start page; a direct page URL skips `app.py`.
- After code changes, restart the app (`docker compose restart datafusion-app`); Streamlit doesn't reload across the Windows bind mount.
