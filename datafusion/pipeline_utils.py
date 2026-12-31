from kagglehub import kagglehub
import re
from urllib.parse import urlparse
import requests
import os
import random
import shutil
import string
import streamlit as st
import time
from pyspark.sql import types
import pyspark.sql.functions as F

from expression_rule import ExpressionError, apply_expression, first_line

# Live mode starts fresh from recent data instead of the earliest offset (seconds back,
# by Kafka record time). MBTA starts 5 minutes before bikes, so the first bike snapshot
# has an MBTA snapshot to match. Weather looks further back: an observation can be 2 hours old.
LIVE_LOOKBACK_S = {"live.mbta": 15 * 60, "live.weather": 2 * 3600}
DEFAULT_LIVE_LOOKBACK_S = 10 * 60


class RuleStepError(Exception):
    """A process in a rule failed: which one (1-based), its operation, and why."""

    def __init__(self, number, operation, reason):
        super().__init__(f"process {number} ({operation}) failed: {reason}")
        self.number, self.operation, self.reason = number, operation, reason


class PipelineUtils:
    """Utility class for handling data ingestion and processing in a data pipeline."""

    def __init__(
        self,
        spark_session=None,
        datasets_state=None,
        datasetpath_state=None,
        views_state=None,
        temp_datasets_state=None,
        pipeline_db=None,
    ):
        # None defaults: a shared {} default would leak state between instances
        self.datasets_state = {} if datasets_state is None else datasets_state
        self.datasetpath_state = {} if datasetpath_state is None else datasetpath_state
        self.views_state = {} if views_state is None else views_state
        self.spark_session_state = spark_session
        self.temp_datasets_state = {} if temp_datasets_state is None else temp_datasets_state
        self.dtypes_map = {
            types.IntegerType(): "int",
            types.StringType(): "string",
            types.DoubleType(): "double",
            types.FloatType(): "float",
            types.BooleanType(): "bool",
            types.TimestampType(): "timestamp",
            types.DateType(): "date",
            types.LongType(): "long",
            types.ShortType(): "short",
            types.ByteType(): "byte",
        }
        self.reverse_dtypes_map = {v: k for k, v in self.dtypes_map.items()}
        self.pipeline_db = pipeline_db
        self.inputs = None
        self.rules = None
        self.fusions = None
        self.targets = None
        self.pipelines = {}
        # set by the pipeline engine: live or replay, and the pipeline's name
        self.mode = "live"
        self.pipeline_name = "pipeline"
        self.fresh_live = False   # a live.* stream was read from recent data: clear live checkpoints and state
        self.time_windows = {}   # fused dataset name -> {role: schema}

    def checkpoint_path(self, dataset):
        """Live and replay runs of a pipeline never share a checkpoint."""
        return os.path.join("checkpoint_dir", self.pipeline_name, self.mode, dataset)

    def target_table(self, table):
        """Replay runs write to <table>_replay, so they never touch live rows."""
        return f"{table}_replay" if self.mode == "replay" else table

    def state_set(self):
        """Window join state set: one per pipeline for live, one for replay."""
        return re.sub(r"[^A-Za-z0-9_]", "_", f"{self.pipeline_name}_{self.mode}").lower()

    @staticmethod
    def stream_start_options(mode, topic, now_s):
        """Kafka start options for a pipeline stream. Live mode reads live.* topics from
        the last few minutes (LIVE_LOOKBACK_S), or from the end if nothing is that recent.
        Replay topics and other topics are read from the earliest offset."""
        if mode == "live" and topic.startswith("live."):
            start_ms = int((now_s - LIVE_LOOKBACK_S.get(topic, DEFAULT_LIVE_LOOKBACK_S)) * 1000)
            return {"startingTimestamp": str(start_ms), "startingOffsetsByTimestampStrategy": "latest"}
        return {"startingOffsets": "earliest"}

    @staticmethod
    def replay_topic(topic):
        """live.bikes -> replay.bikes; other topics are left as they are."""
        return "replay." + topic[len("live."):] if topic.startswith("live.") else topic

    def get_datasets_state(self):
        """Return the current state of datasets."""
        return self.datasets_state

    def get_datasetpath_state(self):
        """Return the current state of dataset paths."""
        return self.datasetpath_state

    def get_views_state(self):
        """Return the current state of views."""
        return self.views_state

    def get_temp_datasets_state(self):
        """Return the current state of temporary datasets."""
        return self.temp_datasets_state

    def get_inputs(self):
        """Return the current state of inputs."""
        return self.inputs
    
    def get_rules(self):
        """Return the current state of rules."""
        return self.rules
    
    def get_fusions(self):
        """Return the current state of fusions."""
        return self.fusions
    
    def get_targets(self):
        """Return the current state of targets."""
        return self.targets
    
    def get_pipelines(self):
        """Return the current state of pipelines."""
        return self.pipelines

    def add_dataset(self, file_name, dataset_path):
        dataset_name = file_name.lower().replace(" ", "_")
        self.datasetpath_state[dataset_name] = dataset_path

    def find_files(self, directory, extensions=[".csv", ".json", ".xlsx"]):
        """Find all files in the directory with the specified extensions."""
        files = []
        for root, dirs, filenames in os.walk(directory):
            for filename in filenames:
                if any(filename.endswith(ext) for ext in extensions):
                    self.add_dataset(filename, os.path.join(root, filename))
                    files.append(os.path.join(root, filename))
        return files

    def import_kaggle_data(self, dataset):
        """Import a dataset from Kaggle and return the DataFrame."""
        print(f"Importing dataset: {dataset}")
        path = kagglehub.dataset_download(dataset)
        self.find_files(path)
        print(f"Dataset downloaded to: {path}")
        return path

    def import_github_raw(self, url):
        """Import a raw file from GitHub and return the DataFrame."""
        file_name = url.split("/")[-1]
        req = requests.get(url)
        url_content = req.content
        os.makedirs("data", exist_ok=True)
        csv_file_name = os.path.join("data", file_name)
        with open(csv_file_name, "wb") as csv_file:
            csv_file.write(url_content)
        self.add_dataset(file_name, csv_file_name)
        return csv_file_name

    def detect_source_type(self, url):
        """Detect the source type from the URL and import the data accordingly."""
        parsed = urlparse(url)
        host = parsed.netloc.lower()
        path = parsed.path.lower()
        if "kaggle" in host.strip() and "datasets" in path.strip():
            dataset_name = path.strip().split("datasets/")[1]
            self.import_kaggle_data(dataset_name)
        elif re.compile(r"raw\.githubusercontent\.com").search(host.strip()):
            self.import_github_raw(url)
        else:
            print("not a kaggle link:", url)

    def random_table_name(self, prefix="table_", length=8):
        """
        Generate a random table name.
        """
        suffix = "".join(
            random.choices(string.ascii_lowercase + string.digits, k=length)
        )
        return prefix + suffix

    def update_data_state_variables(self, dataset_name, data, from_ui=False):
        """
        Update the data state variables for a specific dataset.
        """
        view_name = (
            "_".join(dataset_name.lower().split(" "))
            .replace("-", "_")
            .replace(".", "_")
        )
        view_name = "view_" + view_name
        self.views_state[dataset_name] = {"view_name": view_name}
        self.datasets_state[dataset_name] = data
        self.temp_datasets_state[dataset_name] = self.datasets_state[dataset_name]
        if from_ui:
            self.temp_datasets_state[dataset_name].cache()
            self.temp_datasets_state[dataset_name].createOrReplaceTempView(view_name)

    @staticmethod
    def stream_specs(input_source):
        """The streams of an input source. New inputs keep a list under "Streams";
        older ones saved one stream as a dict under "Stream"."""
        if not input_source:
            return []
        streams = input_source.get("Streams")
        if streams:
            return [s for s in streams if s]
        single = input_source.get("Stream") or {}
        return [single] if single.get("dataframe_name") and single.get("topic_to_subscribe") else []

    @staticmethod
    def table_specs(input_source):
        """The database tables of an input source, under "Tables"."""
        return [t for t in (input_source or {}).get("Tables", []) if t]

    @staticmethod
    def project_jdbc():
        """URL and credentials of the project's PostgreSQL database, from .env."""
        return (
            f"jdbc:postgresql://rk-postgres:5432/{os.environ['POSTGRES_DB']}",
            os.environ["POSTGRES_USER"],
            os.environ["POSTGRES_PASSWORD"],
        )

    def import_data(self, value, import_type, from_ui=True):
        """
        Import data from various sources.
        """
        dataframe_names = []
        query_params = []
        if import_type == "Link":
            urls = re.findall(r"https?://[^\s]+|http?://[^\s]+", value)
            print(len(urls), "urls found", flush=True)
            for url in urls:
                if url == "":
                    continue
                url_split = url.split("?")
                if len(url_split) > 1:  # Remove query parameters if any
                    query_params.append(url_split[1].split("sep=")[1] if 'sep=' in url_split[1] else "")
                else:
                    query_params.append("")
                self.detect_source_type(url_split[0])
            for i, (dataset_name, dataset_path) in enumerate(self.datasetpath_state.items()):
                if dataset_path is None:
                    print(f"Dataset {dataset_name} could not be imported.")
                else:
                    print(f"Importing dataset: {dataset_name} from {dataset_path}")
                    data = None
                    if dataset_path.endswith(".csv"):
                        data = self.spark_session_state.read.csv(
                            dataset_path, header=True
                        )
                    elif dataset_path.endswith(".txt") and query_params[i]!= "":
                        data = (
                            self.spark_session_state.read
                                .option("header", "true")
                                .option("delimiter", query_params[i].encode().decode("unicode_escape"))
                                .csv(dataset_path)
                        )
                    self.update_data_state_variables(
                        dataset_name.split(".")[0], data, from_ui
                    )
                    dataframe_names.append(dataset_name.split(".")[0])
        elif import_type == "Stream":
            if value["stream_from"] == "kafka":
                try:
                    kafka_df = None
                    if from_ui:
                        kafka_df = (
                            self.spark_session_state.read.format("kafka")
                            .option("kafka.bootstrap.servers", value["server_spec"])
                            .option("subscribe", value["topic_to_subscribe"])
                            .option("startingOffsets", "earliest")
                            .load()
                        )
                    else:
                        start = self.stream_start_options(self.mode, value["topic_to_subscribe"], time.time())
                        if "startingTimestamp" in start:
                            self.fresh_live = True
                            print(f"Live stream {value['topic_to_subscribe']} from "
                                  f"{time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(int(start['startingTimestamp']) / 1000))}",
                                  flush=True)
                        kafka_df = (
                            self.spark_session_state.readStream.format("kafka")
                            .option("kafka.bootstrap.servers", value["server_spec"])
                            .option("subscribe", value["topic_to_subscribe"])
                            .options(**start)
                            .load()
                        )
                    print("Stream data imported successfully", flush=True)
                    kafka_df = kafka_df.withColumn(
                        "value", F.expr("cast(value as string)")
                    )
                    kafka_df = kafka_df.filter(kafka_df.value.like("{%"))
                    json_sample = value["schema_skeleton"]
                    schema = F.schema_of_json(json_sample)
                    kafka_df = kafka_df.withColumn(
                        "parsed_json", F.from_json(F.col("value"), schema)
                    ).selectExpr("parsed_json.*")
                    self.update_data_state_variables(
                        value["dataframe_name"], kafka_df, from_ui
                    )
                    dataframe_names.append(value["dataframe_name"])
                except Exception as e:
                    print(f"Error importing stream data: {e}", flush=True)
                    if from_ui:
                        st.error(f"Error importing stream data: {e}")
                        return False
                    raise
        elif import_type == "Table":
            # A table in the project's PostgreSQL database, read as a batch dataset.
            # Credentials come from .env and are never stored with the input source.
            table_name = (value.get("table_name") or "").strip()
            dataframe_name = (value.get("dataframe_name") or "").strip() or table_name
            try:
                if not table_name:
                    raise ValueError("table name is empty")
                url, user, password = self.project_jdbc()
                data = (
                    self.spark_session_state.read.format("jdbc")
                    .option("driver", "org.postgresql.Driver")
                    .option("url", url)
                    .option("dbtable", table_name)
                    .option("user", user)
                    .option("password", password)
                    .load()
                )
                self.update_data_state_variables(dataframe_name, data, from_ui)
                dataframe_names.append(dataframe_name)
                print(f"Table {table_name} imported as {dataframe_name}", flush=True)
            except Exception as e:
                print(f"Error importing table {table_name}: {e}", flush=True)
                if from_ui:
                    st.error(f"Error importing table {table_name}: {e}")
                    return False
                raise
        return True, dataframe_names

    def reset_views(self, dataset_name):
        """
        Reset the views for a specific dataset.
        """
        self.temp_datasets_state[dataset_name] = self.datasets_state[dataset_name]

    def apply_condition(self, dataset_name, filter_source, filter_operator, filter_value, operation = 'filter',value_to_set=None, column_name=None):
        """
        Apply a condition to a specific dataset.
        """
        if column_name in self.temp_datasets_state[dataset_name].columns:
            fallback = F.col(column_name)
        else:
            fallback = F.lit(None)
        match filter_operator:
            case "==":
                if operation == 'filter':
                    self.temp_datasets_state[dataset_name] = (
                        self.temp_datasets_state[dataset_name]
                        .filter(
                            F.col(filter_source) == filter_value
                        )
                    )
                else:
                    self.temp_datasets_state[dataset_name] = self.temp_datasets_state[dataset_name].withColumn(
                        column_name,
                        F.when(F.col(filter_source) == filter_value, value_to_set).otherwise(fallback)
                    )
            case "!=":
                if operation == 'filter':
                    self.temp_datasets_state[dataset_name] = (
                        self.temp_datasets_state[dataset_name]
                        .filter(
                            F.col(filter_source) != filter_value
                        )
                    )
                else:
                    self.temp_datasets_state[dataset_name] = self.temp_datasets_state[dataset_name].withColumn(
                        column_name,
                        F.when(F.col(filter_source) != filter_value, value_to_set).otherwise(fallback)
                    )
            case "<":
                if operation == 'filter':
                    self.temp_datasets_state[dataset_name] = (
                        self.temp_datasets_state[dataset_name]
                        .filter(
                            F.col(filter_source) < filter_value
                        )
                    )
                else:
                    self.temp_datasets_state[dataset_name] = (
                        self.temp_datasets_state[dataset_name]
                        .withColumn(
                            column_name,
                            F.when(F.col(filter_source) < filter_value, value_to_set).otherwise(fallback)
                        )
                    )
            case "<=":
                if operation == 'filter':
                    self.temp_datasets_state[dataset_name] = (
                        self.temp_datasets_state[dataset_name]
                        .filter(
                            F.col(filter_source) <= filter_value
                        )
                    )
                else:
                    self.temp_datasets_state[dataset_name] = (
                        self.temp_datasets_state[dataset_name]
                        .withColumn(
                            column_name,
                            F.when(F.col(filter_source) <= filter_value, value_to_set).otherwise(fallback)
                        )
                    )
            case ">":
                if operation == 'filter':
                    self.temp_datasets_state[dataset_name] = (
                        self.temp_datasets_state[dataset_name]
                        .filter(
                            F.col(filter_source) > filter_value
                        )
                    )
                else:
                    self.temp_datasets_state[dataset_name] = (
                        self.temp_datasets_state[dataset_name]
                        .withColumn(
                            column_name,
                            F.when(F.col(filter_source) > filter_value, value_to_set).otherwise(fallback)
                        )
                    )
            case ">=":
                if operation == 'filter':
                    self.temp_datasets_state[dataset_name] = (
                        self.temp_datasets_state[dataset_name]
                        .filter(
                            F.col(filter_source) >= filter_value
                        )
                    )
                else:
                    self.temp_datasets_state[dataset_name] = (
                        self.temp_datasets_state[dataset_name]
                        .withColumn(
                            column_name,
                            F.when(F.col(filter_source) >= filter_value, value_to_set).otherwise(fallback)
                        )
                    )
            case "contains":
                if operation == 'filter':
                    self.temp_datasets_state[dataset_name] = (
                        self.temp_datasets_state[dataset_name]
                        .filter(
                            F.col(filter_source).contains(filter_value)
                        )
                    )
                else:
                    self.temp_datasets_state[dataset_name] = (
                        self.temp_datasets_state[dataset_name]
                        .withColumn(
                            column_name,
                            F.when(F.col(filter_source).contains(filter_value), value_to_set).otherwise(fallback)
                        )
                    )
            case "startswith":
                if operation == 'filter':
                    self.temp_datasets_state[dataset_name] = (
                        self.temp_datasets_state[dataset_name]
                        .filter(
                            F.col(filter_source).startswith(filter_value)
                        )
                    )
                else:
                    self.temp_datasets_state[dataset_name] = (
                        self.temp_datasets_state[dataset_name]
                        .withColumn(
                            column_name,
                            F.when(F.col(filter_source).startswith(filter_value), value_to_set).otherwise(fallback)
                        )
                    )
            case "endswith":
                if operation == 'filter':
                    self.temp_datasets_state[dataset_name] = (
                        self.temp_datasets_state[dataset_name]
                        .filter(
                            F.col(filter_source).endswith(filter_value)
                        )
                    )
                else:
                    self.temp_datasets_state[dataset_name] = (
                        self.temp_datasets_state[dataset_name]
                        .withColumn(
                            column_name,
                            F.when(F.col(filter_source).endswith(filter_value), value_to_set).otherwise(fallback)
                        )
                    )

    def test_rule(self, rule, from_ui=True, errors=None):
        """
        Test a set of rules against the current dataset state.
        Errors that a process only reports are also appended to `errors`, if given.
        """
        for dataset_name, processes in rule.items():
            self.reset_views(dataset_name)
            for process in processes:
                data_map = process.get("data_map", {})
                if not data_map:
                    return False
                match process["operation"]:
                    case "Cast":
                        column_to_cast = data_map.get("column_to_cast", None)
                        cast_type = data_map.get("cast_type", None)
                        if cast_type and column_to_cast:
                            try:
                                if cast_type == "date":
                                    cast_from = data_map.get("cast_from", None)
                                    cast_to = data_map.get("cast_to", None)
                                    self.temp_datasets_state[
                                        dataset_name
                                    ] = self.temp_datasets_state[
                                        dataset_name
                                    ].withColumn(
                                        column_to_cast,
                                        F.date_format(
                                            F.to_timestamp(F.col(column_to_cast), cast_from),  # parse original
                                            cast_to  # desired output format
                                        )
                                    )
                                else:
                                    self.temp_datasets_state[
                                        dataset_name
                                    ] = self.temp_datasets_state[
                                        dataset_name
                                    ].withColumn(
                                        column_to_cast,
                                        self.temp_datasets_state[dataset_name][
                                            column_to_cast
                                        ].cast(self.reverse_dtypes_map[cast_type]),
                                    )
                                if from_ui:
                                    view_name = self.views_state[dataset_name][
                                        "view_name"
                                    ]
                                    self.temp_datasets_state[
                                        dataset_name
                                    ].createOrReplaceTempView(view_name)
                                    st.toast(
                                        "Cast applied successfully!", icon="✅"
                                    )
                                    time.sleep(0.3)
                            except Exception as e:
                                if errors is not None:
                                    errors.append(first_line(e))
                                if from_ui:
                                    st.error(
                                        f"Error casting column {column_to_cast} to {cast_type}: {e}"
                                    )
                                    time.sleep(0.3)
                        else:
                            if not from_ui:
                                print(
                                    "Column to cast and cast type cannot be empty.",
                                    flush=True,
                                )
                    case "Rename":
                        old_column_name = data_map.get("source_reference", None)
                        new_column_name = data_map.get("data_reference", None)
                        if old_column_name and new_column_name:
                            self.temp_datasets_state[dataset_name] = (
                                self.temp_datasets_state[dataset_name]
                                .withColumnRenamed(old_column_name, new_column_name)
                            )
                            if from_ui:
                                view_name = self.views_state[dataset_name][
                                    "view_name"
                                ]
                                self.temp_datasets_state[
                                    dataset_name
                                ].createOrReplaceTempView(view_name)
                                st.toast("Rename applied successfully!", icon="✅")
                                time.sleep(0.3)
                    case "Filter":
                        filter_source = data_map.get("source_reference", None)
                        filter_value = data_map.get("data_reference", None)
                        filter_operator = data_map.get("operator", None)
                        if filter_source and filter_value and filter_operator:
                            self.apply_condition(
                                dataset_name, filter_source, filter_operator, filter_value
                            )
                            if from_ui:
                                view_name = self.views_state[dataset_name]["view_name"]
                                self.temp_datasets_state[
                                    dataset_name
                                ].createOrReplaceTempView(view_name)
                                st.toast("Filter applied successfully!", icon="✅")
                                time.sleep(0.3)
                    case "Drop":
                        drop_by = data_map.get("drop_by", "")
                        data_reference = data_map.get("data_reference", [])
                        if not data_reference:
                            msg = "Drop skipped: no columns selected."
                            if from_ui:
                                st.toast(msg, icon="❗")
                            else:
                                print(msg, flush=True)
                            continue
                        if data_reference[0] == "All":
                            data_reference = self.datasets_state[
                                dataset_name
                            ].columns
                        if drop_by == "column":
                            self.temp_datasets_state[dataset_name] = (
                                self.temp_datasets_state[dataset_name].drop(
                                    *data_reference
                                )
                            )
                        elif drop_by == "null values":
                            self.temp_datasets_state[dataset_name] = (
                                self.temp_datasets_state[dataset_name].dropna(
                                    subset=data_reference
                                )
                            )
                        elif drop_by == "duplicates":
                            self.temp_datasets_state[dataset_name] = (
                                self.temp_datasets_state[dataset_name].dropDuplicates(
                                    subset=data_reference
                                )
                            )
                        if from_ui:
                            view_name = self.views_state[dataset_name]["view_name"]
                            self.temp_datasets_state[
                                dataset_name
                            ].createOrReplaceTempView(view_name)
                            st.toast("Drop applied successfully!", icon="✅")
                            time.sleep(0.3)
                    case "Fill":
                        failed = False
                        fill_by = data_map.get("fill_by", "")
                        data_reference = data_map.get("data_reference", None)
                        column_name = data_map.get("column_name", None)
                        if fill_by == "column":
                            if data_map.get("apply_filter", False):
                                filter_source = data_map.get("fill_filter_source_reference", None)
                                filter_value = data_map.get("fill_filter_data_reference", None)
                                filter_operator = data_map.get("operator", None)
                                if filter_source and filter_value and filter_operator and data_reference and column_name:
                                    self.apply_condition(dataset_name, filter_source, filter_operator, filter_value, operation='fill', value_to_set=data_reference, column_name=column_name)
                                else:
                                    if from_ui:
                                        failed = True
                                        st.toast("Filter properties missing for Fill operation", icon="❗")
                            else:
                                column_name = data_map.get("column_name", None)
                                if data_reference and column_name:
                                    self.temp_datasets_state[dataset_name] = (
                                        self.temp_datasets_state[dataset_name]
                                        .withColumn(
                                            column_name, F.lit(data_reference)
                                        )
                                    )
                        elif fill_by == "null values":
                            fill_condition = data_map.get("fill_condition", None)
                            value = None
                            if fill_condition == 'mean':
                                value = self.temp_datasets_state[dataset_name].select(F.avg(column_name)).first()[0]
                            elif fill_condition == 'median':
                                value = self.temp_datasets_state[dataset_name].select(F.expr(f"percentile_approx({column_name}, 0.5)")).first()[0]
                            elif fill_condition == 'standard deviation':
                                value = self.temp_datasets_state[dataset_name].select(F.stddev(column_name)).first()[0]
                            if data_reference is not None:
                                value = data_reference
                            self.temp_datasets_state[dataset_name] = (
                                self.temp_datasets_state[dataset_name].fillna({
                                    column_name: value
                                })
                            )
                            if from_ui and value is None:
                                st.toast(
                                    "Fill operation failed, please check the fill condition.",
                                    icon="❗",
                                )
                                failed = True
                        if from_ui and not failed:
                            view_name = self.views_state[dataset_name][
                                "view_name"
                            ]
                            self.temp_datasets_state[
                                dataset_name
                            ].createOrReplaceTempView(view_name)
                            st.toast(
                                "Fill applied successfully!", icon="✅"
                            )
                            time.sleep(0.3)
                    case "Explode":
                        column_name = data_map.get("new_column_name", "")
                        data_source = data_map.get("data_reference", "")
                        print(
                            f"Exploding column {column_name} from data source {data_source}",
                            flush=True,
                        )
                        try:
                            df = self.temp_datasets_state[dataset_name]
                            # explode_outer keeps rows whose list is empty or null (one row, null value)
                            explode = F.explode_outer if data_map.get("keep_empty") else F.explode
                            df = df.withColumn(column_name, explode(data_source))
                            self.temp_datasets_state[dataset_name] = df
                            if from_ui:
                                view_name = self.views_state[dataset_name]["view_name"]
                                self.temp_datasets_state[
                                    dataset_name
                                ].createOrReplaceTempView(view_name)
                                st.toast("Explode applied successfully!", icon="✅")
                                time.sleep(0.3)
                        except Exception as e:
                            if from_ui:
                                st.error(f"Error exploding column {column_name}: {e}")
                            else:
                                print(f"Error exploding column {column_name}: {e}", flush=True)
                            if errors is not None:
                                errors.append(first_line(e))
                    case "Flatten":
                        column_name = data_map.get("new_column_name", "")
                        data_source = data_map.get("data_reference", "")
                        print(
                            f"Flattening column {column_name} from data source {data_source}",
                            flush=True,
                        )
                        try:
                            df = self.temp_datasets_state[dataset_name]
                            df = df.withColumn(column_name, F.col(data_source))
                            self.temp_datasets_state[dataset_name] = df
                            if from_ui:
                                view_name = self.views_state[dataset_name]["view_name"]
                                self.temp_datasets_state[
                                    dataset_name
                                ].createOrReplaceTempView(view_name)
                                st.toast("Flatten applied successfully!", icon="✅")
                                time.sleep(0.3)
                        except Exception as e:
                            if from_ui:
                                st.error(f"Error flattening column {column_name}: {e}")
                            else:
                                print(f"Error flattening column {column_name}: {e}", flush=True)
                            if errors is not None:
                                errors.append(first_line(e))
                    case "Expression":
                        column_name = data_map.get("new_column_name", "")
                        expression = data_map.get("expression", "")
                        try:
                            self.temp_datasets_state[dataset_name] = apply_expression(
                                self.spark_session_state,
                                self.temp_datasets_state[dataset_name],
                                column_name,
                                expression,
                            )
                            if from_ui:
                                view_name = self.views_state[dataset_name]["view_name"]
                                self.temp_datasets_state[dataset_name].createOrReplaceTempView(view_name)
                                st.toast("Expression applied successfully!", icon="✅")
                                time.sleep(0.3)
                        except ExpressionError as e:
                            print(f"Expression for column {column_name} refused: {e}", flush=True)
                            if errors is not None:
                                errors.append(str(e))
                            if from_ui:
                                st.error(f"Expression for column {column_name} refused: {e}")
                            return False
                    case "Save":
                        new_dataframe_name = data_map.get("save_as", "")
                        if new_dataframe_name not in self.temp_datasets_state:
                            self.temp_datasets_state[new_dataframe_name] = (
                                self.temp_datasets_state[dataset_name]
                            )
                            self.views_state[new_dataframe_name] = {
                                "view_name": self.random_table_name(new_dataframe_name)
                            }
                            if from_ui:
                                view_name = self.views_state[dataset_name]["view_name"]
                                self.temp_datasets_state[
                                    dataset_name
                                ].createOrReplaceTempView(view_name)
                                st.toast("Save applied successfully!", icon="✅")
                                time.sleep(0.3)
        return True

    def apply_processes(self, dataset_name, processes):
        """Run `processes` in order on a copy of the loaded dataset and return the result.
        Nothing in this object's state changes. Raises RuleStepError for the first
        process that fails, with its number (1-based), operation and reason."""
        base = self.datasets_state[dataset_name]
        work = PipelineUtils(
            self.spark_session_state,
            {dataset_name: base},
            {},
            {dataset_name: dict(self.views_state.get(dataset_name, {"view_name": f"view_{dataset_name}"}))},
            {dataset_name: base},
        )
        for number, process in enumerate(processes, start=1):
            operation = process.get("operation") or "Cast"
            if not process.get("data_map"):
                raise RuleStepError(number, operation, "its settings are empty")
            # test_rule starts from datasets_state, so chain: each step starts from the last result
            work.datasets_state[dataset_name] = work.temp_datasets_state[dataset_name]
            errors = []
            try:
                ok = work.test_rule({dataset_name: [process]}, from_ui=False, errors=errors)
            except Exception as e:
                raise RuleStepError(number, operation, first_line(e)) from None
            if errors:
                raise RuleStepError(number, operation, errors[0])
            if ok is False:
                raise RuleStepError(number, operation, "it could not be applied")
        return work.temp_datasets_state[dataset_name]

    def get_fusable_columns(self, datasets):
        """
        Get the columns that can be fused from the given datasets.
        """
        dataset = datasets[0]
        fusable_columns = []
        for dtype in self.temp_datasets_state[dataset].dtypes:
            dtype_present = True
            for i in range(1, len(datasets)):
                if dtype not in self.temp_datasets_state[datasets[i]].dtypes:
                    dtype_present = False
                    break
            if dtype_present:
                fusable_columns.append(dtype[0])
        return fusable_columns

    def fuse_datasets(
        self, fusion_name, datasets_to_fuse, fuse_by=None, fuse_on=None, fuse_how="inner"
    ):
        """
        Fuse multiple datasets into a single dataset.
        """
        print(
            f"Fusion dataset: {fusion_name} with datasets: {datasets_to_fuse} by {fuse_by} on {fuse_on} with how {fuse_how}",
            flush=True,
        )
        print("Available datasets:", self.temp_datasets_state.keys(), flush=True)
        dataset_1 = self.temp_datasets_state[datasets_to_fuse[0]]
        for dataset in datasets_to_fuse[1:]:
            if fuse_by == 'column':
                dataset_1 = dataset_1.join(
                    self.temp_datasets_state[dataset], on=fuse_on, how=fuse_how
                )
            else:
                dataset_1 = dataset_1.union(
                    self.temp_datasets_state[dataset]
                )
        self.temp_datasets_state[fusion_name] = dataset_1

    def time_window_fuse(self, fusion_name, roles):
        """Time window fusion (plan Step 5): packs the bike, train and weather
        datasets into one stream; the JDBC upsert target runs the join on it."""
        from window_join_stream import ROLES, tag_streams

        missing = [r for r in ROLES if not (roles or {}).get(r)]
        if missing:
            raise ValueError(f"time window fusion {fusion_name}: no dataset chosen for {missing}")
        dfs = {}
        for role in ROLES:
            name = roles[role]
            if name not in self.temp_datasets_state:
                raise ValueError(f"time window fusion {fusion_name}: dataset {name} not found")
            dfs[role] = self.temp_datasets_state[name]
            if not dfs[role].isStreaming:
                raise ValueError(f"time window fusion {fusion_name}: {name} is not a stream")
        union, schemas = tag_streams(dfs)
        self.temp_datasets_state[fusion_name] = union
        self.time_windows[fusion_name] = schemas
        print(f"Time window fusion {fusion_name}: {roles}", flush=True)

    def export_datasets(self, export_data):
        """
        Export datasets to various formats.
        """
        print(
            f"Exporting datasets: ###################################################",
            flush=True,
        )
        datasets = export_data["datasets"]
        paths = []
        queries = []  # one unstarted streaming query per streamed dataset
        if export_data["type"] == "download":
            for dataset in datasets:
                requested_conversion = export_data["conversions"][dataset]
                is_part_of_stream = dataset in export_data["part_of_stream"]
                if requested_conversion == "parquet":
                    self.temp_datasets_state[dataset].write.parquet(dataset)

                elif requested_conversion == "csv":
                    # self.temp_datasets_state[dataset].write.csv(
                    #     dataset, header=True, mode="overwrite"
                    # )
                    if is_part_of_stream:
                        self.temp_datasets_state[dataset].writeStream.format(
                            "csv"
                        ).option("path", f"{dataset}.{requested_conversion}").start()
                    else:
                        self.temp_datasets_state[dataset].toPandas().to_csv(
                            f"{dataset}.{requested_conversion}", index=False
                        )
                paths.append(f"{dataset}.{requested_conversion}")
        elif export_data["type"] == "console":
            for dataset in datasets:
                is_part_of_stream = dataset in export_data["part_of_stream"]
                if is_part_of_stream:
                    queries.append(
                        self.temp_datasets_state[dataset]
                        .writeStream.format("console")
                        .outputMode("append")
                        .option("checkpointLocation", self.fresh_checkpoint(f"console_{dataset}"))
                    )
                # try:
                #     query.awaitTermination()
                # except KeyboardInterrupt:
                #     query.stop()
        elif export_data["type"] == "jdbc":
            for dataset in datasets:
                queries.extend(self.export_jdbc(export_data, dataset))
        return paths, queries

    def fresh_checkpoint(self, dataset):
        """Checkpoint path of a streaming query. A replay run, and a live run that reads
        from recent data, start without the old checkpoint (it would override the start)."""
        path = self.checkpoint_path(dataset)
        if self.mode == "replay" or self.fresh_live:
            shutil.rmtree(path, ignore_errors=True)
        return path

    def export_jdbc(self, export_data, dataset):
        """JDBC target for one dataset: append, upsert, or the time window join.
        Returns the unstarted streaming queries."""
        from jdbc_upsert import JdbcUpsert
        from window_join import WindowJoinConfig
        from window_join_stream import TimeWindowSink

        df = self.temp_datasets_state[dataset]
        # The project database, login from .env (never stored with the target)
        url, user, password = self.project_jdbc()
        table = self.target_table(export_data["jdbc_table_name"])
        replay = self.mode == "replay"
        checkpoint = self.fresh_checkpoint(dataset) if df.isStreaming else self.checkpoint_path(dataset)

        if dataset in self.time_windows:
            if not df.isStreaming:
                raise ValueError(f"time window dataset {dataset} must come from streams")
            cfg = WindowJoinConfig()
            key = [cfg.driver_key, cfg.driver_time]
            given = export_data.get("key_columns") or key
            if not export_data.get("upsert") or sorted(given) != sorted(key):
                raise ValueError(f"time window dataset {dataset} needs a JDBC target with upsert "
                                 f"on the table key {', '.join(key)}")
            sink = TimeWindowSink(self.spark_session_state, self.time_windows[dataset], url, user, password,
                                  self.state_set(), table, cfg)
            # replay: forget state and empty its table. Live from recent data: forget state, keep the rows.
            sink.prepare(clear=replay or self.fresh_live, keep_output=not replay)
            print(f"Time window join {dataset} -> {table} (state set {self.state_set()})", flush=True)
            return [df.writeStream.foreachBatch(sink).option("checkpointLocation", checkpoint)]

        if export_data.get("upsert"):
            writer = JdbcUpsert(self.spark_session_state, url, user, password, table,
                                export_data.get("key_columns") or [])
            writer.ensure_table(df.schema)
            if replay:
                writer.clear()
            if df.isStreaming:
                return [df.writeStream.foreachBatch(writer).trigger(processingTime="10 seconds")
                        .option("checkpointLocation", checkpoint)]
            writer.write(df)
            return []

        def append_batch(batch_df, batch_id):
            print("Batch id :", str(batch_id))
            (batch_df.write.mode("append").format("jdbc").option("driver", "org.postgresql.Driver")
             .option("url", url).option("dbtable", table).option("user", user)
             .option("password", password).save())

        if df.isStreaming:
            print("Streaming data to JDBC", flush=True)
            return [df.writeStream.foreachBatch(append_batch).trigger(processingTime="10 seconds")
                    .option("checkpointLocation", checkpoint)]
        append_batch(df, 0)
        return []

    def test_spark(self):
        """
        Test the Spark session.
        """
        print(self.spark_session_state)

    def load_input_sources(self, read_only=False):
        """
        Load input sources from the database.
        """
        input_key = None
        input_sources = self.pipeline_db.input_sources
        if not read_only and not list(input_sources.find()):
            input_sources.insert_one({"value": {}})
        for input_source in input_sources.find():
            # print("Input Source:", input_source, flush=True)
            input_key = input_source["_id"]
            self.inputs = input_source["value"]
        return input_key, input_sources

    def load_rules(self, input_source=None, read_only=False):
        """
        Load rules from the database.
        """
        rules_key = None
        if input_source!=None:
            db_rules = self.pipeline_db.db_rules
            if not read_only and not list(
                db_rules.find({"input_source": input_source})
            ):
                db_rules.insert_one(
                    {"input_source": input_source, "value": {}}
                )
            for rules_in_db in db_rules.find(
                {"input_source": input_source}
            ):
                # print("rules_in_db:", rules_in_db, flush=True)
                rules_key = rules_in_db["_id"]
                self.rules = rules_in_db["value"]
            return rules_key, db_rules

    def load_fusions(self, input_source=None, read_only=False):
        """
        Load fusion configurations from the database.
        """
        fusions_key = None
        if input_source !=None:
            db_fusions = self.pipeline_db.db_fusions
            if not read_only and not list(
                db_fusions.find({"input_source": input_source})
            ):
                db_fusions.insert_one(
                    {"input_source": input_source, "value": {}}
                )
            for fusions_in_db in db_fusions.find(
                {"input_source": input_source}
            ):
                # print("fusions_in_db:", fusions_in_db, flush=True)
                fusions_key = fusions_in_db["_id"]
                self.fusions = fusions_in_db["value"]
            return fusions_key, db_fusions

    def load_targets(self, input_source=None, read_only=False):
        """
        Load target configurations from the database.
        """
        targets_key = None
        if input_source != None:
            db_targets = self.pipeline_db.db_targets
            if not read_only and not list(
                db_targets.find({"input_source": input_source})
            ):
                db_targets.insert_one(
                {"input_source": input_source, "value": {}}
            )
            for targets_in_db in db_targets.find(
                {"input_source": input_source}
            ):
                # print("targets_in_db:", targets_in_db, flush=True)
                targets_key = targets_in_db["_id"]
                self.targets = targets_in_db["value"]
            return targets_key, db_targets

    def load_pipelines(self, read_only=False):
        """
        Load pipeline configurations from the database.
        """
        pipe_key = None
        db_pipes = self.pipeline_db.db_pipes
        if not read_only and not list(db_pipes.find()):
            db_pipes.insert_one({"value": {}})
        for pipe in db_pipes.find():
            # print("Pipeline:", pipe, flush=True)
            pipe_key = pipe["_id"]
            self.pipelines = pipe["value"]
        return pipe_key, db_pipes

    def load_active_streams(self):
        """
        Load active pipeline streams from the database.
        """
        active_streams = {}
        db_active_pipe_streams = self.pipeline_db.db_active_pipe_streams
        if not list(db_active_pipe_streams.find()):
            db_active_pipe_streams.insert_one({"value": {}})
        for pipe in db_active_pipe_streams.find():
            # print("Active Pipeline:", pipe, flush=True)
            active_streams_key = pipe["_id"]
            active_streams = pipe["value"]
        return active_streams_key, db_active_pipe_streams, active_streams
