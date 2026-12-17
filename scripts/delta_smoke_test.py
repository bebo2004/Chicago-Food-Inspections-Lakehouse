from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("DeltaCompatibilityCheck")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

test_data = [(1, "Delta Lake works")]
df = spark.createDataFrame(test_data, ["id", "message"])

path = "/chicago/delta_smoke_test"

df.write.format("delta").mode("overwrite").save(path)

print("DELTA TEST DATA:")
spark.read.format("delta").load(path).show()

print("DELTA TABLE HISTORY:")
spark.sql(f"DESCRIBE HISTORY delta.`{path}`").show(truncate=False)

spark.stop()
