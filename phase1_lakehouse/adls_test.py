import os
from spark_session import get_spark, use_adls

assert use_adls(), "Set $env:USE_ADLS = '1' first"
spark = get_spark("adls-test")
path = f"abfss://bronze@{os.environ['ADLS_ACCOUNT']}.dfs.core.windows.net/connection_test"

df = spark.createDataFrame([(1, "A"), (2, "B")], ["id", "label"])
df.write.format("delta").mode("overwrite").save(path)
spark.read.format("delta").load(path).show()
spark.stop()