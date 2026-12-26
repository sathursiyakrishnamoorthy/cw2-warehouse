import os, sys
sys.path.insert(0, "phase1_lakehouse")
from pyspark.sql import functions as F
from spark_session import get_spark, lake_path

OUT = "data/export"
os.makedirs(OUT, exist_ok=True)
spark = get_spark("export")
silver = spark.read.format("delta").load(lake_path("silver"))
gold = spark.read.format("delta").load(lake_path("gold"))

cols = ["record_id", "product_id", "category", "primary_metric", "secondary_metric",
        "target_label", "event_timestamp", "summary_context", "src_Section_ID",
        "src_Stock_Capacity", "src_Temperature_C", "src_Humidity_pct", "src_Transport_Delay_sec"]
s = (silver.select(*cols)
     .withColumn("event_timestamp", F.date_format("event_timestamp", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
     .toPandas().sort_values("record_id").reset_index(drop=True))
s.to_csv(f"{OUT}/silver_export.csv", index=False)                    # for ADX

docs = (s.sample(n=min(1000, len(s)), random_state=42).sort_values("record_id")   # seed 42, documented
        [["record_id", "product_id", "category", "primary_metric", "secondary_metric", "target_label"]]
        .rename(columns={"record_id": "id"}))
docs.to_json(f"{OUT}/cosmos_docs.json", orient="records", indent=2)  # for Cosmos
docs.to_parquet(f"{OUT}/cosmos_docs.parquet", index=False)          # Streamlit fallback
gold.toPandas().to_parquet(f"{OUT}/gold.parquet", index=False)

print("silver rows:", len(s), "| cosmos docs:", len(docs), "| distinct products in docs:", docs["product_id"].nunique())
print(docs.groupby("product_id").size().describe().round(1))
spark.stop()