"""Run the Step 0 batch pipeline through the engine without the UI and check the result.

Run inside the app container:
    docker exec datafusion-app python3 scripts/smoke_batch_pipeline.py

Layers: Source (3 CSVs from raw GitHub) > Processor (cast + filter) >
Fusion (left join) > two JDBC Targets in PostgreSQL. Expected rows are computed
separately with pandas from the local copies in data/. Exits 1 on any mismatch.
"""

import os
import sys

import pandas as pd
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from pipeline_engine import Pipeline  # noqa: E402

RAW = "https://raw.githubusercontent.com/Rohith-Kumar-S/datafusion-pipeline/main/datafusion/data"
DATA = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data")
JDBC_URL = f"jdbc:postgresql://rk-postgres:5432/{os.environ['POSTGRES_DB']}"
USER = os.environ["POSTGRES_USER"]
PASSWORD = os.environ["POSTGRES_PASSWORD"]
SALES_TABLE = "smoke_sales"
FUSED_TABLE = "smoke_customers_churn"


def spark_session():
    jar = os.path.join(DATA, "..", "dependencies", "jars", "postgresql-42.7.7.jar")
    return (
        SparkSession.builder.appName("DataFusionSmoke")
        .config("spark.jars", jar)
        .config("spark.sql.ansi.enabled", False)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", 8)
        .config("spark.ui.enabled", False)
        .getOrCreate()
    )


def jdbc_target(dataset, table):
    return {
        "layer_type": "Target",
        "layer_selection": {
            "type": "jdbc",
            "datasets": [dataset],
            "part_of_stream": [],
            "jdbc_url": JDBC_URL,
            "jdbc_table_name": table,
            "jdbc_username": USER,
            "jdbc_password": PASSWORD,
        },
    }


PIPELINE = [
    {
        "layer_type": "Source",
        "layer_selection": {
            "Link": {
                "source_links": " ".join(
                    f"{RAW}/{f}" for f in ("sales_data.csv", "fake_customers.csv", "churn.csv")
                )
            },
            "Stream": {},
        },
    },
    {
        "layer_type": "Processor",
        "layer_selection": {
            "sales_data": [
                {"operation": "Cast", "data_map": {"column_to_cast": "Sales", "cast_type": "double"}},
                {
                    "operation": "Filter",
                    "data_map": {"source_reference": "Branch", "operator": "==", "data_reference": "Branch A"},
                },
            ]
        },
    },
    {
        "layer_type": "Fusion",
        "layer_selection": [
            {
                "fused_dataset_name": "customers_churn",
                "datasets_to_fuse": ["fake_customers", "churn"],
                "fuse_by": "column",
                "fuse_on": "customerID",
                "fuse_how": "left",
            }
        ],
    },
    jdbc_target("sales_data", SALES_TABLE),
    jdbc_target("customers_churn", FUSED_TABLE),
]


def drop_tables(spark):
    """The JDBC target only appends, so start from empty tables each run."""
    # The driver jar is on Spark's classloader, which DriverManager can't see,
    # so create the driver directly.
    props = spark._jvm.java.util.Properties()
    props.setProperty("user", USER)
    props.setProperty("password", PASSWORD)
    conn = spark._jvm.org.postgresql.Driver().connect(JDBC_URL, props)
    try:
        stmt = conn.createStatement()
        for table in (SALES_TABLE, FUSED_TABLE):
            stmt.execute(f"DROP TABLE IF EXISTS {table}")
    finally:
        conn.close()


def read_table(spark, table):
    return (
        spark.read.format("jdbc")
        .option("driver", "org.postgresql.Driver")
        .option("url", JDBC_URL)
        .option("dbtable", table)
        .option("user", USER)
        .option("password", PASSWORD)
        .load()
        .toPandas()
    )


def expected_sales():
    df = pd.read_csv(os.path.join(DATA, "sales_data.csv"))
    df = df[df["Branch"] == "Branch A"].copy()
    df["Sales"] = df["Sales"].astype(float)
    return df


def expected_customers_churn():
    customers = pd.read_csv(os.path.join(DATA, "fake_customers.csv"), dtype=str)
    churn = pd.read_csv(os.path.join(DATA, "churn.csv"), dtype=str, encoding="utf-8-sig")
    churn = churn.rename(columns={"customerId": "customerID"})
    return customers.merge(churn, on="customerID", how="left")


def main():
    spark = spark_session()
    print("Spark version:", spark.version, flush=True)
    drop_tables(spark)

    progress = {0: {}}
    Pipeline(spark=spark).execute(PIPELINE, 0, progress)
    print("Engine status:", progress[0], flush=True)

    failures = []

    got = read_table(spark, SALES_TABLE)
    exp = expected_sales()
    print(f"{SALES_TABLE}: columns={list(got.columns)} rows={len(got)} expected={len(exp)}", flush=True)
    if len(got) != len(exp):
        failures.append(f"{SALES_TABLE} row count {len(got)} != {len(exp)}")
    if set(got.get("Branch", pd.Series(dtype=str)).unique()) != {"Branch A"}:
        failures.append(f"{SALES_TABLE} has branches other than Branch A")
    if "Sales" in got and abs(got["Sales"].astype(float).sum() - exp["Sales"].sum()) > 1e-6:
        failures.append(f"{SALES_TABLE} Sales sum {got['Sales'].sum()} != {exp['Sales'].sum()}")

    got = read_table(spark, FUSED_TABLE)
    exp = expected_customers_churn()
    matched = got.iloc[:, -1].notna().sum() if len(got.columns) else 0
    exp_matched = exp["churn"].notna().sum()
    print(
        f"{FUSED_TABLE}: columns={list(got.columns)} rows={len(got)} expected={len(exp)} "
        f"churn matched={matched} expected={exp_matched}",
        flush=True,
    )
    if len(got) != len(exp):
        failures.append(f"{FUSED_TABLE} row count {len(got)} != {len(exp)}")
    if matched != exp_matched:
        failures.append(f"{FUSED_TABLE} churn matches {matched} != {exp_matched}")

    spark.stop()
    if failures:
        print("SMOKE TEST FAILED:", *failures, sep="\n  ", flush=True)
        sys.exit(1)
    print("SMOKE TEST PASSED", flush=True)


if __name__ == "__main__":
    main()
