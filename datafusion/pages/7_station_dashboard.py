"""Step 6: latest station conditions, as a table and a map. Live or replayed."""

from datetime import datetime, timezone

import pandas as pd
import pydeck as pdk
import streamlit as st

import dashboard as dash
from pipeline_utils import PipelineUtils

BOSTON_VIEW = pdk.ViewState(latitude=42.355, longitude=-71.085, zoom=11.6, pitch=0)

# ---------- settings (sidebar, kept for the session) ----------

if st.session_state.get("pipeline_db") is None or st.session_state.get("spark") is None:
    st.warning("Open this page from the app's start page, which connects to Spark and MongoDB first.")
    st.stop()

now = datetime.now(timezone.utc)
run = dash.latest_replay_run(st.session_state.pipeline_db)

with st.sidebar:
    st.subheader("Dashboard settings")
    if "dash_mode" not in st.session_state:   # chosen once per session, then the user's choice
        st.session_state.dash_mode = dash.default_mode(run, now)
    mode = st.segmented_control("Data", ["Live", "Replay"], required=True, key="dash_mode",
                                help="Live reads station_conditions. Replay reads station_conditions_replay. "
                                     "The default is Replay while a replay run is running or less than 2 h old.")
    low_bikes = st.number_input("Low bikes: at most", 0, 30, dash.DEFAULT_LOW_BIKES, key="dash_low_bikes")
    long_wait = st.number_input("Long train wait: at least (min)", 1.0, 60.0, dash.DEFAULT_LONG_WAIT, 1.0,
                                key="dash_long_wait", help="A long wait in either direction counts.")
    stop_only = not st.checkbox("Show stations without a train stop", key="dash_all_stations")
    refresh_s = st.select_slider("Refresh every (s)", [2, 3, 5, 10, 30], value=3, key="dash_refresh")

mode = mode or "Live"
table = dash.REPLAY_TABLE if mode == "Replay" else dash.LIVE_TABLE


def legend_html():
    items = []
    for cat in ("both", "low", "wait", "ok"):
        label, (r, g, b), _ = dash.CATEGORIES[cat]
        items.append(f'<span style="display:inline-block;width:12px;height:12px;border-radius:6px;'
                     f'background:rgb({r},{g},{b});margin:0 4px 0 14px;vertical-align:middle"></span>{label}')
    return "".join(items)


def row_style(row):
    tint = dash.CATEGORIES[row["category"]][2]
    return [f"background-color:{tint};color:#111" if tint else ""] * len(row)


@st.fragment(run_every=f"{refresh_s}s")
def snapshot_view():
    now = datetime.now(timezone.utc)
    current_run = dash.latest_replay_run(st.session_state.pipeline_db) if mode == "Replay" else None
    t, rows = dash.fetch_snapshot(st.session_state.spark, PipelineUtils.project_jdbc(), table, stop_only)

    level, text = dash.banner(mode, t, current_run, now)
    getattr(st, level)(text)
    if t is None:
        return

    view = dash.view_rows(rows, low_bikes, long_wait)
    weather = next((r for r in view if r.get("temp_c") is not None or r.get("precipitation")), {})
    st.markdown(f"**{dash.summary_line([r['category'] for r in view])}** "
                f"({len(view)} stations shown · weather {weather.get('temp_c', '–')} °C, "
                f"{weather.get('precipitation') or 'no precipitation reading'})")
    st.markdown(legend_html(), unsafe_allow_html=True)

    order = {"ok": 0, "wait": 1, "low": 2, "both": 3}   # highlighted points drawn on top
    points = sorted(view, key=lambda r: order[r["category"]])
    layer = pdk.Layer("ScatterplotLayer", data=pd.DataFrame(points)[
                          ["lon", "lat", "color", "station_name", "bikes_available", "docks_available",
                           "stop", "wait_a", "wait_b", "flag"]],
                      get_position="[lon, lat]", get_fill_color="color", get_radius=70,
                      radius_min_pixels=3, radius_max_pixels=12, pickable=True)
    st.pydeck_chart(
        pdk.Deck(layers=[layer], initial_view_state=BOSTON_VIEW, map_style=None,
                 tooltip={"html": "<b>{station_name}</b><br/>{bikes_available} bikes, {docks_available} docks"
                                  "<br/>{stop}<br/>{wait_a}<br/>{wait_b}<br/><i>{flag}</i>"}),
        height=420, key="dash_map")

    df = pd.DataFrame([{
        "category": r["category"],
        "Station": r["station_name"],
        "Bikes": r["bikes_available"],
        "Docks": r["docks_available"],
        "Train stop": r["stop"],
        "Dist. (m)": None if r["stop_distance_m"] is None else round(r["stop_distance_m"]),
        "Next train": r["wait_a"],
        "Next train, other way": r["wait_b"],
        "Highlight": r["flag"],
    } for r in view])
    st.dataframe(df.style.apply(row_style, axis=1), hide_index=True, height=520, key="dash_table",
                 column_order=[c for c in df.columns if c != "category"],
                 column_config={  # fits 1500 px with the sidebar open: station and stop give way first
                     "Station": st.column_config.TextColumn(width=165),
                     "Bikes": st.column_config.NumberColumn(width=48),
                     "Docks": st.column_config.NumberColumn(width=50),
                     "Train stop": st.column_config.TextColumn(width=120),
                     "Dist. (m)": st.column_config.NumberColumn(width=62),
                     "Next train": st.column_config.TextColumn(width=295),
                     "Next train, other way": st.column_config.TextColumn(width=295)})
    st.caption("† The stop is shared by several lines: the wait is the soonest train in that direction "
               "across all of them. The table shows conditions side by side. It does not show that a train "
               "wait or the weather caused a bike shortage. Stops are matched by straight line distance.")


st.subheader("Station conditions")
snapshot_view()
