import os
import sys

import pytest

# Let tests import the app's modules (jobs/, pipeline_utils, ...) from /app
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

APP = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@pytest.fixture(scope="session")
def spark():
    """One local Spark session for the whole test run, set up like the app's:
    Postgres driver, ANSI off, UTC. The Kafka connector is in the image."""
    from pyspark.sql import SparkSession

    s = (
        SparkSession.builder.appName("DataFusionTests")
        .config("spark.jars", os.path.join(APP, "dependencies", "jars", "postgresql-42.7.7.jar"))
        .config("spark.sql.ansi.enabled", False)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", 4)
        .config("spark.default.parallelism", 4)
        .config("spark.ui.showConsoleProgress", False)
        .config("spark.ui.enabled", False)
        .getOrCreate()
    )
    yield s
    s.stop()
