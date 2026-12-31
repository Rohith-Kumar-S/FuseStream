import os
import sys

import pytest

# Let tests import the app's modules (jobs/, pipeline_utils, ...) from /app
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

APP = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4"  # same as app.py


@pytest.fixture(scope="session")
def spark():
    """One local Spark session for the whole test run, set up like the app's:
    Postgres driver, Kafka connector, ANSI off, UTC."""
    from pyspark.sql import SparkSession

    s = (
        SparkSession.builder.appName("DataFusionTests")
        .config("spark.jars", os.path.join(APP, "dependencies", "jars", "postgresql-42.7.7.jar"))
        .config("spark.jars.packages", KAFKA_PACKAGE)
        .config("spark.sql.ansi.enabled", False)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", 4)
        .config("spark.ui.enabled", False)
        .getOrCreate()
    )
    yield s
    s.stop()
