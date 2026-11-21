"""Member 6 job: energy_cleaned (Kafka) -> energy_readings + energy_alerts (SQL Server).

For every micro-batch:
  * parse the JSON readings,
  * store the well-formed ones in energy_readings,
  * run the anomaly rules and store alerts in energy_alerts,
  * malformed messages never reach energy_readings (they would violate the
    table's CHECK/NOT NULL rules) but DO produce an `invalid_reading` alert.

Windowed analytics (energy_analytics) are Member 5's part: call
db_writer.upsert(...) the same way from that query's foreachBatch.
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import energy_quality as eq
from db_writer import upsert

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "energy_cleaned")
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "earliest")  # only used on the first run
CHECKPOINT_DIR = os.getenv(
    "SPARK_CHECKPOINT_DIR", "/opt/spark/work-dir/checkpoints/energy-to-sqlserver"
)


def process_batch(batch_df, batch_id: int) -> None:
    if batch_df.isEmpty():
        return
    batch_df = batch_df.persist()
    try:
        validated = eq.with_validity(eq.parse_readings(batch_df)).persist()
        try:
            readings = eq.valid_readings(validated)
            alerts = eq.build_alerts(validated)

            upsert(readings, "energy_readings", eq.READING_COLUMNS, ["reading_id"])
            upsert(alerts, "energy_alerts", eq.ALERT_COLUMNS, ["alert_id"])

            print(
                f"batch {batch_id}: {readings.count()} readings, "
                f"{alerts.count()} alerts written"
            )
        finally:
            validated.unpersist()
    finally:
        batch_df.unpersist()


def main() -> None:
    spark = (
        SparkSession.builder.appName("EnergyToSqlServer")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", STARTING_OFFSETS)
        .option("maxOffsetsPerTrigger", "500")
        .load()
        .select(F.col("value").cast("string").alias("value"))
    )

    query = (
        stream.writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="5 seconds")
        .start()
    )
    print(f"Reading {KAFKA_TOPIC}, writing to SQL Server...")
    query.awaitTermination()


if __name__ == "__main__":
    main()
