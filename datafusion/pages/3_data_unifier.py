from time import time
import streamlit as st
from pyspark.sql import types
from pyspark.sql.functions import to_date, col
from bson.objectid import ObjectId
import time

from pipeline_utils import PipelineUtils
from window_join import WindowJoinConfig
from window_join_stream import ROLE_LABELS, ROLES, check_role_columns

pipeline_utils = PipelineUtils(temp_datasets_state=st.session_state.temp_datasets,
    pipeline_db=st.session_state.pipeline_db)


def add_process(fusion):
    """Add a new process to the fusion."""
    st.session_state.temp_fusions[fusion].append(
        {"datasets_to_fuse": []}
    )

def update_datasets_to_fuse(i, datasets_to_fuse):
    """Update the datasets to fuse for a specific process."""
    st.session_state.temp_fusions[fusion][i]["datasets_to_fuse"] = datasets_to_fuse


def update_fuse_how(i, option):
    """Update the fuse how for a specific process."""
    if option != "--Select an option--":
        st.session_state.temp_fusions[fusion][i]["fuse_how"] = option


def get_new_dataset_name(datasets_to_fuse):
    """Generate a new dataset name based on the datasets to fuse."""
    return "_".join([dataset.split(".")[0] for dataset in datasets_to_fuse])

def update_fuse_on(i, option):
    """Update the fuse on for a specific process."""
    st.session_state.temp_fusions[fusion][i]["fuse_on"] = option

def update_fuse_by(i, option):
    """Update the fuse by for a specific process."""
    if option != "--Select an option--":
        st.session_state.temp_fusions[fusion][i]["fuse_by"] = option


def update_time_window_role(i, role, option):
    """Set which dataset plays a role (bikes, trains, weather) in a time window process."""
    tw = st.session_state.temp_fusions[fusion][i].setdefault("time_window", {})
    if option == "--Select an option--":
        tw.pop(role, None)
    else:
        tw[role] = option


def dataset_columns(name, processes):
    """Columns of a dataset as this session sees it: a loaded dataset, or a column
    join made by an earlier process of this fusion. None if unknown."""
    if name in st.session_state.temp_datasets:
        return list(st.session_state.temp_datasets[name].columns)
    for p in processes:
        if p.get("fused_dataset_name") == name and p.get("fuse_by") == "column":
            cols = []
            for d in p.get("datasets_to_fuse", []):
                c = dataset_columns(d, [q for q in processes if q is not p])
                if c is None:
                    return None
                cols += [x for x in c if x not in cols]
            return cols
    return None


def time_window_problems(processes):
    """Missing role choices in time window processes, for the Save check."""
    return [f"process {n}: choose a dataset for {', '.join(r for r in ROLES if not p.get('time_window', {}).get(r))}"
            for n, p in enumerate(processes, start=1)
            if p.get("fuse_by") == "time window" and any(not p.get("time_window", {}).get(r) for r in ROLES)]


def update_fusion_name(i, name):
    """Update the fusion name for a specific process."""
    if name != "":
        st.session_state.temp_fusions[fusion][i]["fused_dataset_name"] = name


# a, b = st.columns([2, 9], gap="small")

# with b:
if st.session_state.input_loaded == "":
    st.session_state.temp_datasets = {}
    st.session_state.datasets = {}
    st.session_state.views = {}
    st.session_state.imported_data = []
    st.warning("No data found to fuse", icon="⚠️")
else:
    fusions_key, db_fusions = pipeline_utils.load_fusions(st.session_state.input_loaded)
    if not st.session_state.fusions:
        st.session_state.fusions = pipeline_utils.get_fusions()
    fusions = None
    fusion_selection = st.segmented_control(
        "**Fusion builder**",
        ["Create fusion", "Load fusion"],
        selection_mode="single",
        default="Create fusion",
        key="fusion_selection",
    )
    fusion = f"fusion_{st.session_state.total_fusions+1}"

    col1, col2, col3, col4 = st.columns([4, 2, 2, 10], vertical_alignment="bottom")
    with col2:
        if st.button("Save fusion", disabled=fusion_selection == "Load fusion"):
            if st.session_state[f"{fusion}"] != "":
                temp = st.session_state.temp_fusions[fusion]
                new_fusion_name = st.session_state[f"{fusion}"]
                problems = time_window_problems(temp)
                if problems:
                    st.toast("Time window: " + "; ".join(problems), icon="❌")
                    time.sleep(0.2)
                elif new_fusion_name not in st.session_state.fusions:
                    del st.session_state.temp_fusions[fusion]
                    st.session_state.fusions[new_fusion_name] = temp
                    for fusion_key in st.session_state.fusions[new_fusion_name]:
                        st.session_state.fusion_dataset_names.append(
                            fusion_key["fused_dataset_name"]
                        )
                        part_of_stream = False
                        for dataset in fusion_key["datasets_to_fuse"]:
                            if dataset in st.session_state.part_of_stream:
                                part_of_stream = True
                        if part_of_stream:
                            st.session_state.part_of_stream.append(
                                fusion_key["fused_dataset_name"]
                            )

                    st.session_state.fusion_dataset_names = list(
                        set(st.session_state.fusion_dataset_names)
                    )
                    db_fusions.update_one(
                            {"_id": ObjectId(fusions_key)},
                            {
                                "$set": {
                                    "value": st.session_state.fusions,
                                    "input_source": st.session_state.input_loaded,
                                }
                            },
                        )
                    st.session_state.fusions = {}
                    for db_fusion in db_fusions.find({"input_source": st.session_state.input_loaded}):
                        print("Fusion Source:", db_fusion, flush=True)
                        st.session_state.fusions = db_fusion["value"]
                    st.toast("fusion created successfully!", icon="✅")
                    time.sleep(0.2)
                else:
                    st.toast(
                        f"fusion '{new_fusion_name}' already exists.", icon="❌"
                    )
                    time.sleep(0.2)
            else:
                st.toast("fusion name can't be empty.", icon="❌")
                time.sleep(0.2)

    with col1:
        if fusion_selection != "Create fusion":
            fusion = st.selectbox(
                "Select fusion",
                options=list(st.session_state.fusions.keys()),
                index=0,
                key="selected_fusion",
                disabled=fusion_selection == "Create fusion",
                label_visibility="collapsed",
                help="Select a fusion to load.",
            )
            fusions = st.session_state.fusions
        else:
            if fusion not in st.session_state.temp_fusions:
                st.session_state.temp_fusions[fusion] = []
            st.text_input(
                "fusion Name",
                key=f"{fusion}",
                disabled=fusion_selection != "Create fusion",
                help="Enter a name for the fusion.",
                label_visibility="collapsed",
                placeholder="fusion name",
            )
            fusions = st.session_state.temp_fusions

    with col3:
        if st.button("Add Process", disabled=fusion_selection == "Load fusion"):
            pass
            add_process(fusion)
            st.toast("Process added successfully!", icon="✅")
            time.sleep(0.3)

    with st.container(height=462):

        for i, process in enumerate(fusions[fusion]):
            col1, col2, col3 = st.columns([4, 3, 1], vertical_alignment="bottom")
            options = list(st.session_state.temp_datasets.keys())
            options.extend(st.session_state.fusion_dataset_names)
            options.extend(fusions[fusion][i].get("datasets_to_fuse", []))
            # datasets made by earlier processes of this fusion
            options.extend(p.get("fused_dataset_name") for p in fusions[fusion][:i] if p.get("fused_dataset_name"))
            options = list(dict.fromkeys(options))
            datasets_to_fuse = col1.multiselect(
                "Datasets to fuse",
                options=options,
                default=fusions[fusion][i].get("datasets_to_fuse", []),
                key=f"datasets_to_fuse_{i}",
                help="Select datasets to fuse.",
                on_change=lambda i=i: update_datasets_to_fuse(
                    i, st.session_state[f"datasets_to_fuse_{i}"]
                ),
                disabled=fusion_selection == "Load fusion",
            )

            if "fused_dataset_name" not in fusions[fusion][i]:
                fusions[fusion][i]["fused_dataset_name"] = ""

            with col2:
                st.text_input(
                    "Fused dataset name",
                    value=fusions[fusion][i]["fused_dataset_name"],
                    key=f"fused_dataset_name_{i}",
                    disabled=fusion_selection == "Load fusion",
                    on_change=lambda i=i: update_fusion_name(
                        i, st.session_state[f"fused_dataset_name_{i}"]
                    ),
                    help="Enter a name for the fused dataset.",
                )
            with col3:
                st.button(
                    "🗑️",  # delete icon
                    help="Delete this process",
                    key=f"delete_process_{i}",
                    use_container_width=True,
                    disabled=fusion_selection == "Load fusion",
                    on_click=lambda p=process: fusions[fusion].remove(p),
                )
            col1, col2, col3 = st.columns([2, 2, 11])
            if len(datasets_to_fuse) > 1:
                options = ["--Select an option--", "row", "column", "time window"]
                with col1:
                    fuse_by = st.selectbox(
                        label="Fuse by",
                        options=options,
                        index=options.index(fusions[fusion][i].get("fuse_by", options[0])),
                        key=f"fuse_by_{i}",
                        on_change=lambda i=i: update_fuse_by(
                            i, st.session_state[f"fuse_by_{i}"]
                        ),
                        help="Select how to fuse the datasets.",
                    )
                if fuse_by == "column":
                    with col3:
                        st.text_input(
                            "Fuse on",
                            value=fusions[fusion][i].get("fuse_on", ""),
                            key=f"fuse_on_{i}",
                            on_change=lambda i=i: update_fuse_on(
                                i, st.session_state[f"fuse_on_{i}"]
                            ),
                            help="Select columns to fuse.",
                        )

                    options = ['--Select an option--', "inner", "left", "right", "outer"]
                    with col2:
                        option = st.selectbox(
                            label="Fuse how",
                            options=options,
                            index=options.index(fusions[fusion][i].get("fuse_how", options[0])),
                            key=f"fuse_how_{i}",
                            on_change=lambda i=i: update_fuse_how(
                                i, st.session_state[f"fuse_how_{i}"]
                            ),
                            disabled=fusion_selection == "Load fusion",
                            help="Select how to fuse the datasets.",
                        )
                if fuse_by == "time window":
                    tw = fusions[fusion][i].get("time_window", {})
                    role_cols = st.columns(3)
                    for k, role in enumerate(ROLES):
                        role_options = ["--Select an option--"] + list(datasets_to_fuse)
                        current = tw.get(role, role_options[0])
                        with role_cols[k]:
                            st.selectbox(
                                ROLE_LABELS[role],
                                options=role_options,
                                index=role_options.index(current) if current in role_options else 0,
                                key=f"tw_{role}_{i}",
                                on_change=lambda role=role, i=i: update_time_window_role(
                                    i, role, st.session_state[f"tw_{role}_{i}"]
                                ),
                                disabled=fusion_selection == "Load fusion",
                            )
                    lines = []
                    for role in ROLES:
                        name = tw.get(role)
                        if not name:
                            continue
                        cols = dataset_columns(name, fusions[fusion][:i])
                        if cols is None:
                            lines.append(f"- **{role}** ({name}): columns are checked when the pipeline runs")
                            continue
                        missing, missing_optional = check_role_columns(role, cols)
                        if missing:
                            lines.append(f"- ⚠️ **{role}** ({name}) has no column(s): {', '.join(missing)}")
                        else:
                            extra = f" (optional, not found: {', '.join(missing_optional)})" if missing_optional else ""
                            lines.append(f"- ✅ **{role}** ({name}) has the columns it needs{extra}")
                    if lines:
                        st.markdown("\n".join(lines))
                        st.caption("Checked against the datasets as they are in this session. Rules are applied "
                                   "when the pipeline runs; click Test Rule on Process Data to see their columns here.")
                    cfg = WindowJoinConfig()
                    with st.expander("Time window rules"):
                        st.markdown(
                            f"- One output row per station per bike `event_time`. Bike rows drive the join.\n"
                            f"- **Trains:** the newest full MBTA snapshot at or before the bike time, at most "
                            f"{int(cfg.max_snapshot_age.total_seconds() // 60)} minutes old. Wait = soonest predicted "
                            f"arrival (departure if no arrival) after the bike time at `nearest_stop`, per "
                            f"`direction_id`, in minutes rounded to 0.1. Canceled trips and skipped stops are skipped.\n"
                            f"- A bike row waits for a newer MBTA snapshot, or is written with empty waits once the "
                            f"newest bike time is {int(cfg.train_timeout.total_seconds() // 60)} minutes past it.\n"
                            f"- **Weather:** for `temp_c` and `precipitation` separately, the latest observation in the "
                            f"{int(cfg.weather_lookback.total_seconds() // 3600)} hours before the bike time that has a value.\n"
                            f"- Rows are revised when late records arrive. Needs a JDBC target with upsert on "
                            f"`station_id, event_time`.\n"
                            f"- Columns needed. Bikes: {', '.join(cfg.driver_columns)}. Trains: {cfg.train_time}, "
                            f"{cfg.train_trip}, {cfg.train_size}, plus {cfg.train_platform}, {cfg.train_stop}, "
                            f"{cfg.train_direction}, {cfg.train_arrival}, {cfg.train_departure}, "
                            f"{cfg.train_trip_status}, {cfg.train_stop_status}. Weather: {cfg.weather_time}, "
                            f"{', '.join(cfg.weather_columns)}."
                        )
            st.write("---")
                    

# with a:
#     st.write(st.session_state.temp_fusions)
