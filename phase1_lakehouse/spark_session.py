import os
import sys

# Windows-only settings so Spark finds Java and Hadoop helper files
if os.name == "nt":
    os.environ["HADOOP_HOME"] = r"C:\hadoop"
    os.environ["JAVA_HOME"] = r"C:\Program Files\Eclipse Adoptium\jdk-17.0.21.10002-hotspot"
    os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]
    os.environ["PYSPARK_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


def use_adls():
    return os.environ.get("USE_ADLS") == "1"


def lake_path(layer, table=None):
    """Local folder by default; ADLS Gen2 path when USE_ADLS=1."""
    if use_adls():
        account = os.environ["ADLS_ACCOUNT"].strip()
        return f"abfss://{layer}@{account}.dfs.core.windows.net/{table or 'warehouse_iot'}"
    return f"delta_{table or layer}"


def get_spark(app_name="cw2"):
    print("LAKE MODE:", "ADLS Gen2" if use_adls() else "LOCAL folders")
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    extra = []
    if use_adls():
        account = os.environ["ADLS_ACCOUNT"].strip()
        key = os.environ["ADLS_KEY"].strip()
        host = f"{account}.dfs.core.windows.net"
        builder = (
            builder
            .config(f"spark.hadoop.fs.azure.account.auth.type.{host}", "SharedKey")
            .config(f"spark.hadoop.fs.azure.account.key.{host}", key)
        )
        extra = ["org.apache.hadoop:hadoop-azure:3.3.4"]
    return configure_spark_with_delta_pip(builder, extra_packages=extra).getOrCreate()