import os
import time
from datetime import datetime, timedelta, timezone

from pipeline_utils import PipelineUtils
from pyspark.sql import SparkSession


def Spark_Data_Fusion():
    """
    Create a Spark session for the DataFusion application.
    """
    return SparkSession.builder.appName("DataFusion").getOrCreate()


class Pipeline:
    """
    A class representing a data pipeline.
    """
    def __init__(self, spark=None, mode="live", pipeline_name="pipeline"):
        self.pipeline = []
        self.spark = spark
        if self.spark is None:
            self.spark = Spark_Data_Fusion()
        self.datasets = {}
        self.dataset_paths = {}
        self.views = {}
        self.temp_datasets = {}
        self.pipeline_utils = PipelineUtils(self.spark,
                                self.datasets,
                                self.dataset_paths,
                                self.views,
                                self.temp_datasets)
        self.exported_paths = []
        self.queries = []
        if mode not in ("live", "replay"):
            raise ValueError(f"unknown mode {mode}")
        self.mode = mode
        self.pipeline_utils.mode = mode
        self.pipeline_utils.pipeline_name = pipeline_name
        
    def execute(self, pipeline, j, progress_data):
        """Execute the pipeline by running each layer in sequence."""
        self.pipeline = pipeline
        self.run_pipeline(j, progress_data)

    def get_pipeline(self):
        return self.pipeline
    
    def get_exported_paths(self):
        """Return the paths of the datasets exported by the pipeline."""
        return self.exported_paths
    
    def get_queries(self):
        """Return the unstarted streaming queries from every Target layer."""
        return self.queries

    def run_pipeline(self, j, progress_data):
        """Run the pipeline by executing each layer in sequence."""
        pipeline = self.pipeline
        pipeline_utils = self.pipeline_utils
        user_interupt = False

        if not pipeline:
            raise ValueError("Pipeline is empty. Please add layers to the pipeline.")

        # Ensure the first layer is a Source
        if pipeline[0]["layer_type"] != "Source":
            raise ValueError("The first layer must be a Source layer.")

        # Process each layer in the pipeline
        for i, layer in enumerate(pipeline):
            if layer["layer_type"] == "Source":
                print(f"Executing Source layer", flush=True)
                source = layer["layer_selection"]
                if (source.get("Link") or {}).get("source_links"):
                    pipeline_utils.import_data(source["Link"]["source_links"], "Link", from_ui=False)
                for stream in PipelineUtils.stream_specs(source):
                    if self.mode == "replay":   # replay.* topics instead of live.*
                        stream = {**stream, "topic_to_subscribe": PipelineUtils.replay_topic(stream["topic_to_subscribe"])}
                    print(f"Stream {stream['dataframe_name']} from topic {stream['topic_to_subscribe']}", flush=True)
                    pipeline_utils.import_data(stream, "Stream", from_ui=False)
                for table in PipelineUtils.table_specs(source):
                    pipeline_utils.import_data(table, "Table", from_ui=False)
                print(f"Source layer executed successfully with datasets", flush=True)
            elif layer["layer_type"] == "Processor":
                print(f"Executing Processor layer", flush=True)
                success = pipeline_utils.test_rule(layer["layer_selection"], from_ui=False)
                if success:
                    print(f"Processor layer executed successfully with datasets", flush=True)
                else:
                    # Raise so the executor shows the failure instead of a finished pipeline
                    raise ValueError("Processor layer failed. Please check the rules.")
                
            elif layer["layer_type"] == "Fusion":
                print(f"Executing Fusion layer", flush=True)
                # Run every fusion process in order; later ones may use earlier outputs
                for fusion in layer["layer_selection"]:
                    if fusion.get("fuse_by") == "time window":
                        pipeline_utils.time_window_fuse(fusion["fused_dataset_name"], fusion.get("time_window"))
                        continue
                    pipeline_utils.fuse_datasets(fusion["fused_dataset_name"],
                                        fusion["datasets_to_fuse"],
                                        fusion["fuse_by"],
                                        fusion.get("fuse_on", None),
                                        fusion.get("fuse_how", None))
                print(f"Fusion layer executed successfully with datasets", flush=True)
            elif layer["layer_type"] == "Target":
                print(f"Executing Target layer", flush=True)
                paths, queries = pipeline_utils.export_datasets(layer["layer_selection"])
                self.exported_paths.extend(paths)
                self.queries.extend(queries)
                print(f"Target layer executed successfully with datasets exported to {self.exported_paths}", flush=True)
                
            progress = int(10 + (90 / len(pipeline)) + (i * (90 / len(pipeline))))
            print(f"Progress: {progress}%", flush=True)
            progress_data[j]['progress'] = progress
            progress_data[j]['status'] = f'Layer {layer["layer_type"]} executed successfully.'


def wait_for_replay(progress_data, j, clicked_at, timeout_s=1800, poll_s=1.0):
    """Replay mode: start reading only once a replay run has recreated the
    replay.* topics. A run already in progress (started in the last 2 hours)
    counts, otherwise wait for one that starts after the Execute click.
    Returns the run record, or None if the pipeline was stopped while waiting."""
    from pymongo import MongoClient

    runs = MongoClient(os.environ["MONGO_URI"] + "/?authSource=admin")["datafusion"]["replay_runs"]
    iso = lambda d: d.strftime("%Y-%m-%dT%H:%M:%SZ")
    recent = iso(datetime.now(timezone.utc) - timedelta(hours=2))
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        run = runs.find_one({"$or": [{"status": "running", "started_at": {"$gte": recent}},
                                     {"started_at": {"$gte": iso(clicked_at)}}]},
                            sort=[("started_at", -1)])
        if run:
            return run
        if "stopped" in progress_data.get(j, {}).get("status", ""):
            return None
        time.sleep(poll_s)
    raise TimeoutError("no replay run started within 30 minutes")
