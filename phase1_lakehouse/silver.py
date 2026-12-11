from pyspark.sql import functions as F
from spark_session import get_spark, lake_path

BRONZE_PATH = lake_path("bronze")
SILVER_PATH = lake_path("silver")

spark = get_spark("silver")
bronze = spark.read.format("delta").load(BRONZE_PATH)

# 1. Native columns: cast to proper types and prefix with src_
native_types = {
    "Timestamp": "string", "Warehouse_ID": "string", "Section_ID": "string",
    "Shelf_ID": "string", "Product_ID": "string", "RFID_Tag_ID": "string",
    "Current_Stock_Level": "int", "Stock_Capacity": "int",
    "Temperature_C": "double", "Humidity_%": "double",
    "Order_ID": "string", "Order_Quantity": "int",
    "Order_Fulfillment_Time_sec": "int", "Picking_Route_ID": "string",
    "Agent_ID": "string", "Transport_Delay_sec": "int",
    "Actual_Demand": "int", "Target": "int",
}
native_cols = [
    F.col(f"`{n}`").cast(t).alias("src_" + n.replace("%", "pct"))
    for n, t in native_types.items()
]
base = bronze.select(
    *native_cols, "source_row_number", "ingest_timestamp", "source_file", "source_system"
)

# 2. Derived columns (Table 3, Track EVEN)
silver_all = (
    base
    .withColumn("record_id", F.concat_ws(
        ":", F.col("source_file"),
        F.lpad(F.col("source_row_number").cast("string"), 5, "0")))
    .withColumn("product_id", F.trim(F.col("src_Product_ID")))
    .withColumn("category", F.col("src_Warehouse_ID"))          # warehouse, not a merchandise category
    .withColumn("primary_metric", F.col("src_Current_Stock_Level").cast("double"))      # units
    .withColumn("secondary_metric", F.col("src_Order_Fulfillment_Time_sec").cast("double"))  # seconds
    .withColumn("target_label", F.col("src_Target"))
    .withColumn("event_timestamp", F.to_timestamp("src_Timestamp"))   # original source time
    .withColumn("summary_context", F.format_string(
        "GENERATED: Warehouse %s section %s: product %s has %d of %d units on shelf %s "
        "(%.0f%% full); temperature %.1f C; humidity %.1f%%; transport delay %d s.",
        F.col("src_Warehouse_ID"), F.col("src_Section_ID"), F.col("product_id"),
        F.col("src_Current_Stock_Level"), F.col("src_Stock_Capacity"), F.col("src_Shelf_ID"),
        F.col("src_Current_Stock_Level") / F.col("src_Stock_Capacity") * 100,
        F.col("src_Temperature_C"), F.col("src_Humidity_pct"),
        F.col("src_Transport_Delay_sec")))
    .withColumn("scd_value", F.col("src_Current_Stock_Level").cast("double"))
    # data-quality flag (derived): stock higher than shelf capacity
    .withColumn("dq_stock_exceeds_capacity",
                F.col("src_Current_Stock_Level") > F.col("src_Stock_Capacity"))
)

# 3. Reject invalid/empty product_id (expected format: P followed by digits)
valid = F.col("product_id").isNotNull() & F.col("product_id").rlike(r"^P[0-9]+$")
silver = silver_all.filter(valid).dropDuplicates(["record_id"])
rejected_count = silver_all.filter(~valid).count()

# 4. Write Silver, partitioned by category
silver.write.format("delta").mode("overwrite").partitionBy("category").save(SILVER_PATH)

# 5. Checks
out = spark.read.format("delta").load(SILVER_PATH)
print("Bronze rows:", bronze.count())
print("Rejected rows:", rejected_count)
print("Silver rows:", out.count())
print("Distinct record_id:", out.select("record_id").distinct().count())
print("Stock exceeds capacity:", out.filter("dq_stock_exceeds_capacity").count())
out.groupBy("category").count().orderBy("category").show()
out.printSchema()
out.select("record_id", "product_id", "category", "primary_metric", "secondary_metric",
           "target_label", "event_timestamp", "summary_context").show(3, truncate=False)
spark.stop()