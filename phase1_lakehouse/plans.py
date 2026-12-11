import io
import time
import statistics
import contextlib
from pyspark.sql import functions as F
from spark_session import get_spark, lake_path

SILVER_PATH = lake_path("silver")
RUNS = 5

spark = get_spark("plans")
silver = spark.read.format("delta").load(SILVER_PATH)

# DataFrame version (Catalyst-optimised)
# Low outcome (Track EVEN): stock/capacity utilisation < 0.25 when capacity > 0
df_result = (
    silver
    .filter((F.col("src_Stock_Capacity") > 0) &
            (F.col("src_Current_Stock_Level") / F.col("src_Stock_Capacity") < 0.25))
    .groupBy("category", "src_Section_ID")
    .count()
)

# RDD version (low-level: filter, map, reduceByKey) 
rdd_result = (
    silver.select("category", "src_Section_ID",
                  "src_Current_Stock_Level", "src_Stock_Capacity")
    .rdd
    .filter(lambda r: r["src_Stock_Capacity"] > 0
            and r["src_Current_Stock_Level"] / r["src_Stock_Capacity"] < 0.25)
    .map(lambda r: ((r["category"], r["src_Section_ID"]), 1))
    .reduceByKey(lambda a, b: a + b)
)


def timed(fn):
    times = []
    out = None
    for _ in range(RUNS):
        t0 = time.perf_counter()
        out = fn()
        times.append(time.perf_counter() - t0)
    return out, times


df_out, df_times = timed(lambda: df_result.collect())
rdd_out, rdd_times = timed(lambda: rdd_result.collect())

# Correctness check
df_dict = {(r["category"], r["src_Section_ID"]): r["count"] for r in df_out}
rdd_dict = dict(rdd_out)
print("Results identical:", df_dict == rdd_dict)
print("Low-outcome records:", sum(df_dict.values()), "in", len(df_dict), "groups")

#  Timing 
print("\nRuntime (seconds):")
for name, t in [("RDD", rdd_times), ("DataFrame", df_times)]:
    print(f"{name:10s} first run {t[0]:.3f} | median of {RUNS}: "
          f"{statistics.median(t):.3f} | all: {[round(x, 3) for x in t]}")

# Plans (captured so they are saved to a file)
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    print("===== RDD lineage: toDebugString() =====")
    print(rdd_result.toDebugString().decode("utf-8"))
    print("\n===== DataFrame: explain(extended=True) =====")
    df_result.explain(extended=True)
text = buf.getvalue()
print("\n" + text)
with open("plans_output.txt", "w", encoding="utf-8") as f:
    f.write(text)
print("Plans saved to plans_output.txt")
input("\nSpark UI is open at http://localhost:4040 ")
spark.stop()
spark.stop()