import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import energy_quality as eq
from db_writer import upsert

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")

KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "energy_cleaned")
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "latest")  
CHECKPOINT_DIR = os.getenv(
    "SPARK_CHECKPOINT_DIR", "/opt/spark/work-dir/checkpoints/energy-aggregations"
)


WINDOW_DURATION = os.getenv("WINDOW_DURATION", "1 hour")
WATERMARK = "2 minutes"

ANALYTICS_COLUMNS = [
    "window_start", "window_end", "device_id", "device_type", "location",
    "flow_type", "total_energy_kwh", "average_power_w", "maximum_power_w",
    "reading_count",
]
KEY_COLUMNS = ["window_start", "window_end", "device_id", "flow_type"]
UPDATE_COLUMNS = [
    "total_energy_kwh", "average_power_w", "maximum_power_w", "reading_count",
]


def aggregate_windows(valid):
    """One time window (default 1 hour) per device and flow_type.

    flow_type is a grouping key, so consumption and generation never mix.
    """
    return (
        valid.groupBy(
            F.window("measured_at", WINDOW_DURATION),
            "device_id", "device_type", "location", "flow_type",
        )
        .agg(
            F.sum("energy_kwh").alias("total_energy_kwh"),
            F.avg("power_w").alias("average_power_w"),
            F.max("power_w").alias("maximum_power_w"),
            F.count("*").cast("int").alias("reading_count"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "device_id", "device_type", "location", "flow_type",
            "total_energy_kwh", "average_power_w", "maximum_power_w", "reading_count",
        )
    )


def save_batch(batch_df, batch_id: int) -> None:
    """Each micro-batch holds the windows that changed: update them or insert new ones."""
    if batch_df.isEmpty():
        return
    upsert(
        batch_df,
        "energy_analytics",
        ANALYTICS_COLUMNS,
        KEY_COLUMNS,
        update_columns=UPDATE_COLUMNS,
    )
    print(f"batch {batch_id}: {batch_df.count()} window rows upserted into energy_analytics")


def main() -> None:
    spark = (
        SparkSession.builder.appName("EnergyAggregations")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # 1) Read from Kafka: bytes -> string
    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", STARTING_OFFSETS)
        .option("maxOffsetsPerTrigger", "500")
        .load()
        .select(F.col("value").cast("string").alias("value"))
    )

    
    valid = (
        eq.with_validity(eq.parse_readings(stream))
        .filter(F.col("invalid_reason").isNull())
    )

    
    aggregated = aggregate_windows(valid.withWatermark("measured_at", WATERMARK))

    
    query = (
        aggregated.writeStream.outputMode("update")
        .foreachBatch(save_batch)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="10 seconds")
        .start()
    )
    print(f"Reading {KAFKA_TOPIC}, aggregating into energy_analytics...")
    query.awaitTermination()


if __name__ == "__main__":
    main()