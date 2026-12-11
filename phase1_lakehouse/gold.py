from pyspark.sql import functions as F
from spark_session import get_spark, lake_path

SILVER_PATH = lake_path("silver")
GOLD_PATH = lake_path("gold")

spark = get_spark("gold")
silver = spark.read.format("delta").load(SILVER_PATH)

gold = (
    silver.groupBy("category", "product_id")
    .agg(
        F.count("*").alias("record_count"),
        F.round(F.avg("primary_metric"), 2).alias("avg_primary_metric"),      # units on shelf
        F.round(F.avg("secondary_metric"), 2).alias("avg_secondary_metric"),  # seconds
        # target_label is 0/1, so its average is the share of at-risk records
        F.round(F.avg(F.col("target_label").cast("double")), 4).alias("positive_target_rate"),
    )
)

gold.write.format("delta").mode("overwrite").save(GOLD_PATH)

out = spark.read.format("delta").load(GOLD_PATH)
print("Gold rows (warehouse x product groups):", out.count())
print("Sum of record_count (should be 2500):", out.agg(F.sum("record_count")).first()[0])
print("Distinct products:", out.select("product_id").distinct().count())
out.orderBy(F.desc("positive_target_rate")).show(10)
out.orderBy("category", "product_id").show(5)
spark.stop()