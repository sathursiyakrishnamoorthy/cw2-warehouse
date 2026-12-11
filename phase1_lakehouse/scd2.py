import random
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable
from spark_session import get_spark, lake_path

SILVER_PATH = lake_path("silver")
DIM_PATH = lake_path("gold", "dim_productstate")
SEED = 42
CHANGE_TS = "2024-01-19 00:00:00"   # fixed, synthetic effective time
MAX_PRODUCTS = 500                   # brief: up to 500 (or all if fewer)

spark = get_spark("scd2")
silver = spark.read.format("delta").load(SILVER_PATH)

# 1. Baseline dimension: latest reading per product
w = Window.partitionBy("product_id").orderBy(
    F.col("event_timestamp").desc(), F.col("record_id").desc())

baseline = (
    silver.withColumn("rn", F.row_number().over(w)).filter("rn = 1")
    .select(
        "product_id",
        "scd_value",                                   # current stock level (units)
        F.col("event_timestamp").alias("valid_from"),
        F.lit(None).cast("timestamp").alias("valid_to"),
        F.lit(True).alias("is_current"),
        F.lit("source: latest reading per product").alias("change_origin"),
    )
)
baseline.write.format("delta").mode("overwrite").save(DIM_PATH)

# 2. Deterministic synthetic change batch
base_rows = sorted(
    [(r.product_id, r.scd_value) for r in baseline.collect()])[:MAX_PRODUCTS]
rng = random.Random(SEED)
batch = []
for pid, old in base_rows:
    if rng.random() < 0.4:
        new = old                                    # unchanged product
    else:
        new = float(max(0, round(old * rng.uniform(0.5, 1.5))))
    batch.append((pid, new))

updates = (
    spark.createDataFrame(batch, ["product_id", "scd_value"])
    .withColumn("valid_from", F.lit(CHANGE_TS).cast("timestamp"))
    .withColumn("change_origin", F.lit("SYNTHETIC change batch (seed 42)"))
)

# 3. Change detection (computed BEFORE the merge and cached, so it is not
#    re-evaluated against the already-updated table afterwards)
dim = DeltaTable.forPath(spark, DIM_PATH)
current = dim.toDF().filter("is_current = true").select(
    "product_id", F.col("scd_value").alias("old_value"))

changed = (
    updates.join(current, "product_id", "inner")
    .filter(F.col("scd_value") != F.col("old_value"))
    .drop("old_value")
    .cache()
)
changed_count = changed.count()
sample_ids = [r.product_id for r in changed.orderBy("product_id").limit(5).collect()]

# Changed rows get a NULL merge_key so they never match -> they are INSERTED
# as the new version. Every update row also carries its product_id as
# merge_key so the matching current row gets CLOSED.
staged = (
    changed.withColumn("merge_key", F.lit(None).cast("string"))
    .unionByName(updates.withColumn("merge_key", F.col("product_id")))
)

# 4. One atomic MERGE
(
    dim.alias("dim")
    .merge(staged.alias("s"),
           "dim.product_id = s.merge_key AND dim.is_current = true")
    .whenMatchedUpdate(
        condition="dim.scd_value <> s.scd_value",
        set={"is_current": F.lit(False), "valid_to": F.col("s.valid_from")})
    .whenNotMatchedInsert(values={
        "product_id": F.col("s.product_id"),
        "scd_value": F.col("s.scd_value"),
        "valid_from": F.col("s.valid_from"),
        "valid_to": F.lit(None).cast("timestamp"),
        "is_current": F.lit(True),
        "change_origin": F.col("s.change_origin")})
    .execute()
)

# 5. Verification and evidence
final = spark.read.format("delta").load(DIM_PATH)
print("Products in change batch:", len(batch))
print("Products whose value changed:", changed_count)
print("Total dimension rows:", final.count(), "(expected", 100 + changed_count, ")")
print("Current rows:", final.filter("is_current").count(), "(expected 100)")
print("Closed rows:", final.filter("NOT is_current").count(), "(expected", changed_count, ")")
bad = final.filter("is_current").groupBy("product_id").count().filter("count != 1").count()
print("Products without exactly 1 current version:", bad, "(expected 0)")
print("Sample products shown below:", sample_ids)

latest = DeltaTable.forPath(spark, DIM_PATH).history().agg(F.max("version")).first()[0]

print("\nBEFORE the MERGE (Delta version", latest - 1, "):")
(spark.read.format("delta").option("versionAsOf", latest - 1).load(DIM_PATH)
    .filter(F.col("product_id").isin(sample_ids))
    .orderBy("product_id").show(truncate=False))

print("AFTER the MERGE (Delta version", latest, "):")
(final.filter(F.col("product_id").isin(sample_ids))
    .orderBy("product_id", "valid_from").show(truncate=False))

DeltaTable.forPath(spark, DIM_PATH).history(2).select(
    "version", "operation", "operationMetrics").show(truncate=False)
spark.stop()