from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("EnergyMonitoringTest")
    .getOrCreate()
)

print("PySpark is working!")
print("Spark version:", spark.version)

spark.range(5).show()

spark.stop()
