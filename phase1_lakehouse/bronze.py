from pyspark.sql import functions as F
from spark_session import get_spark, lake_path

SOURCE_PATH = "data/raw/warehouse_iot_dataset.csv"
BRONZE_PATH = lake_path("bronze")

spark = get_spark("bronze")

raw = (
    spark.read.option("header", True)
    .option("inferSchema", False)      # keep every column as raw text
    .csv(SOURCE_PATH)
)

bronze = (
    raw
    # row position in the source file (0-based); the file is small enough
    # to be read as a single partition, so ids follow file order
    .withColumn("source_row_number", F.monotonically_increasing_id())
    .withColumn("ingest_timestamp", F.current_timestamp())
    .withColumn("source_file", F.element_at(F.split(F.input_file_name(), "/"), -1))
    .withColumn("source_system",
                F.lit("Kaggle: colabsss/warehouse-iot-multi-source-operations-data"))
)

bronze.write.format("delta").mode("overwrite").save(BRONZE_PATH)

check = spark.read.format("delta").load(BRONZE_PATH)
print("Bronze rows:", check.count())
print("Row numbers:", check.agg(F.min("source_row_number"), F.max("source_row_number")).first())
check.show(5, truncate=False)
spark.stop()