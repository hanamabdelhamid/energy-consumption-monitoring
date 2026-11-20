"""Starter Spark Structured Streaming job.

Reads the NiFi-cleaned topic and prints valid energy readings to the console.
This is an integration smoke test; add windowed analytics and PostgreSQL writes
in later project milestones.
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "energy_cleaned")
CHECKPOINT_DIR = os.getenv(
    "SPARK_CHECKPOINT_DIR", "/opt/spark/work-dir/checkpoints/energy-smoke-test"
)

energy_reading_schema = StructType(
    [
        StructField("schema_version", StringType(), True),
        StructField("reading_id", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("device_type", StringType(), True),
        StructField("location", StringType(), True),
        StructField("flow_type", StringType(), True),
        StructField("power_w", DoubleType(), True),
        StructField("voltage_v", DoubleType(), True),
        StructField("current_a", DoubleType(), True),
        StructField("interval_seconds", IntegerType(), True),
        StructField("energy_kwh", DoubleType(), True),
    ]
)


def main() -> None:
    spark = (
        SparkSession.builder.appName("EnergyConsumption-Kafka-SmokeTest")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    readings = (
        kafka_stream.selectExpr("CAST(value AS STRING) AS json_value")
        .select(from_json(col("json_value"), energy_reading_schema).alias("reading"))
        .select("reading.*")
        .where(col("reading_id").isNotNull())
    )

    query = (
        readings.writeStream.format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("checkpointLocation", CHECKPOINT_DIR)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
