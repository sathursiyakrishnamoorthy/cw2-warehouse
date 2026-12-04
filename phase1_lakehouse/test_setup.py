from spark_session import get_spark

spark = get_spark("setup-test")
df = spark.createDataFrame([(1, "A"), (2, "B")], ["id", "label"])
df.write.format("delta").mode("overwrite").save("delta_test")
spark.read.format("delta").load("delta_test").show()
spark.stop()