"""Step 6 dashboard: display rules on hand-made rows, and the page on the real tables
(read only) through Streamlit AppTest."""

import os
from datetime import datetime, timedelta, timezone

import pytest

import dashboard as dash

NOW = datetime(2027, 1, 5, 13, 30, tzinfo=timezone.utc)
APP = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
needs_services = pytest.mark.skipif(
    "MONGO_URI" not in os.environ or "POSTGRES_DB" not in os.environ, reason="needs the Compose databases")


def row(sid, bikes, w0=None, w1=None, docks=5, **kw):
    return {"station_id": sid, "station_name": f"S {sid}", "bikes_available": bikes, "docks_available": docks,
            "next_train_min_0": w0, "next_train_min_1": w1, **kw}


# ---------- mode and banner ----------

def test_default_mode_follows_recent_or_running_replay():
    iso = lambda d: d.strftime("%Y-%m-%dT%H:%M:%SZ")
    assert dash.default_mode(None, NOW) == "Live"
    assert dash.default_mode({"status": "finished", "started_at": iso(NOW - timedelta(minutes=30))}, NOW) == "Replay"
    assert dash.default_mode({"status": "finished", "started_at": iso(NOW - timedelta(hours=3))}, NOW) == "Live"
    assert dash.default_mode({"status": "running", "started_at": iso(NOW - timedelta(hours=3))}, NOW) == "Replay"


def test_replay_banner_shows_replayed_time_speed_and_window():
    run = {"speed": "10", "start_local": "07:30", "end_local": "08:30", "date": "2027-01-05", "status": "running"}
    level, text = dash.banner("Replay", datetime(2027, 1, 5, 12, 41, 58, tzinfo=timezone.utc), run, NOW)
    assert level == "info"
    assert text == "REPLAY · replayed time Jan 05 07:41:58 Boston time · 10x · window 07:30–08:30 on 2027-01-05 · running"
    assert dash.speed_text("max") == "max speed" and dash.speed_text("2.5") == "2.5x"


def test_live_banner_shows_age_and_warns_when_stale():
    level, text = dash.banner("Live", NOW - timedelta(seconds=42), None, NOW)
    assert (level, text) == ("success", "LIVE · snapshot 08:29:18 Boston time · 42 s ago")
    level, text = dash.banner("Live", NOW - timedelta(minutes=12), None, NOW)
    assert level == "warning" and "12 min ago" in text
    assert dash.banner("Live", None, None, NOW)[0] == "warning"


# ---------- rows ----------

def test_wait_cell_names_the_direction():
    assert dash.wait_cell("Alewife", 4.2, False) == "Alewife in 4.2 min"
    assert dash.wait_cell("Green Line westbound · Ashmont/Braintree", 3.0, True) == \
        "Green Line westbound · Ashmont/Braintree in 3.0 min †"
    assert dash.wait_cell("Bowdoin", None, False) == "Bowdoin: no prediction"
    assert dash.wait_cell(None, None, None) == ""
    assert dash.wait_cell(None, 5.0, False) == "Next train in 5.0 min"   # never "dir 0"


def test_category_low_wait_both_and_limits():
    assert dash.category(row("a", 2), 2, 10) == "low"                     # at the limit counts
    assert dash.category(row("a", 3, w1=10.0), 2, 10) == "wait"           # either direction counts
    assert dash.category(row("a", 0, w0=12.5), 2, 10) == "both"
    assert dash.category(row("a", 3, w0=9.9), 2, 10) == "ok"
    assert dash.category(row("a", 0, w0=12.5), 0, 15) == "low"            # limits are settings


def test_view_rows_sorted_with_summary():
    rows = [row("a", 5), row("b", 2, w0=11.0), row("c", 1, docks=9), row("d", 1, docks=2), row("e", 7, w1=20.0),
            row("f", 0, w1=15.0)]
    view = dash.view_rows(rows, 2, 10)
    # both problems first (by fewest bikes), then the rest by fewest bikes and most docks
    assert [r["station_id"] for r in view] == ["f", "b", "c", "d", "a", "e"]
    cats = [r["category"] for r in view]
    assert cats == ["both", "both", "low", "low", "ok", "wait"]
    assert dash.summary_line(cats) == \
        "4 stations low on bikes, 2 of them also with a long train wait. 1 other station with a long train wait only."
    assert dash.summary_line(["ok"]) == "0 stations low on bikes, 0 of them also with a long train wait."
    assert view[0]["flag"] == "Low on bikes and long train wait" and view[4]["flag"] == ""


def test_snapshot_sql_only_known_tables():
    assert "WHERE c.nearest_stop IS NOT NULL" in dash.snapshot_sql(dash.LIVE_TABLE, True)
    assert "WHERE" not in dash.snapshot_sql(dash.REPLAY_TABLE, False)
    with pytest.raises(ValueError):
        dash.snapshot_sql("users; drop table x", True)


def test_map_draws_both_problems_larger_and_on_top():
    view = dash.view_rows([row("a", 0, w0=12.0), row("b", 5), row("c", 0), row("d", 5, w1=11.0)], 2, 10)
    points = dash.map_points(view)
    assert [p["category"] for p in points] == ["ok", "wait", "low", "both"]   # drawn last = on top
    radius = {p["category"]: p["radius"] for p in points}
    assert radius["both"] > radius["low"] == radius["wait"] == radius["ok"]


def test_weather_text_names_no_precipitation():
    assert dash.weather_text([row("a", 1, temp_c=-2.8, precipitation="none")]) == "-2.8 °C, no rain or snow"
    assert dash.weather_text([row("a", 1, temp_c=None, precipitation="snow")]) == "– °C, snow"
    assert dash.weather_text([row("a", 1)]) == "– °C, no precipitation reading"


# ---------- page on the real tables ----------

@needs_services
@pytest.mark.parametrize("mode", ["Replay", "Live"])
def test_page_renders_both_modes(spark, mode):
    from pymongo import MongoClient
    from streamlit.testing.v1 import AppTest

    client = MongoClient(os.environ["MONGO_URI"] + "/?authSource=admin")
    at = AppTest.from_file(os.path.join(APP, "pages", "7_station_dashboard.py"), default_timeout=120)
    at.session_state["spark"] = spark
    at.session_state["pipeline_db"] = client["datafusion"]
    at.session_state["dash_mode"] = mode
    at.run()
    client.close()
    assert not at.exception
    banners = [e.value for e in (*at.info, *at.success, *at.warning)]
    assert any(b.startswith(mode.upper()) for b in banners)
    text = "\n".join(m.value for m in at.markdown)
    if any("no rows" in b or "no replayed rows" in b for b in banners):
        return
    assert "low on bikes" in text
    assert "dir 0" not in text and "dir 1" not in text
