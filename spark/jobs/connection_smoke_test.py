import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import lit

spark = (
    SparkSession.builder
    .appName("EnergyConnectionSmokeTest")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

messages = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:19092")
    .option("subscribe", "energy_cleaned")
    .option("startingOffsets", "latest")
    .option("maxOffsetsPerTrigger", "30")
    .load()
    .selectExpr(
        "CAST(value AS STRING) AS message",
        "topic",
        "CAST(partition AS INT) AS kafka_partition",
        "CAST(offset AS BIGINT) AS kafka_offset"
    )
)


def save_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    result = batch_df.withColumn(
        "batch_id", lit(batch_id)
    )

    (
        result.write
        .format("jdbc")
        .option("url", os.environ["POSTGRES_JDBC_URL"])
        .option("dbtable", "spark_connection_smoke_test")
        .option("user", os.environ["POSTGRES_USER"])
        .option("password", os.environ["POSTGRES_PASSWORD"])
        .option("driver", "org.postgresql.Driver")
        .mode("append")
        .save()
    )

    print(f"Successfully saved batch {batch_id}!")


query = (
    messages.writeStream
    .foreachBatch(save_batch)
    .outputMode("append")
    .option(
        "checkpointLocation",
        "/tmp/connection-smoke-test"
    )
    .trigger(processingTime="5 seconds")
    .start()
)

print("Spark is listening to energy_cleaned...")

query.awaitTermination()
--