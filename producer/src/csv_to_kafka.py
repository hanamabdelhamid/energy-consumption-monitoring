import csv
import os
from pathlib import Path

from src.kafka_producer import publish_readings, close_producer


CSV_PATH = Path(
    os.getenv("CSV_FILE", "/app/data/energy_readings.csv")
)

BATCH_SIZE = int(os.getenv("BATCH_SIZE", "500"))

REQUIRED_COLUMNS = {
    "schema_version",
    "reading_id",
    "timestamp",
    "device_id",
    "device_type",
    "location",
    "flow_type",
    "power_w",
    "voltage_v",
    "current_a",
    "interval_seconds",
    "energy_kwh",
}


def parse_number(value):
    try:
        return float(value)
    except (ValueError, TypeError):
        return value


def row_to_message(row):
    message = {
        "schema_version": row["schema_version"],
        "reading_id": row["reading_id"],
        "device_type": row["device_type"],
        "location": row["location"],
        "flow_type": row["flow_type"],
        "power_w": parse_number(row["power_w"]),
        "voltage_v": parse_number(row["voltage_v"]),
        "interval_seconds": int(row["interval_seconds"]),
        "energy_kwh": parse_number(row["energy_kwh"]),
    }

    timestamp = row["timestamp"]
    if timestamp == "12345":
        message["timestamp"] = 12345
    else:
        message["timestamp"] = timestamp

    if row["device_id"].strip():
        message["device_id"] = row["device_id"]

    if row["current_a"].strip():
        message["current_a"] = parse_number(row["current_a"])

    return message


def publish_csv():
    if not CSV_PATH.is_file():
        raise FileNotFoundError(f"CSV file not found: {CSV_PATH}")

    total_published = 0
    batch = []

    print(f"Reading CSV file: {CSV_PATH}")
    print(f"Publishing batches of {BATCH_SIZE} records to Kafka...\n")

    with CSV_PATH.open(
        "r",
        newline="",
        encoding="utf-8-sig",
    ) as csv_file:

        reader = csv.DictReader(csv_file)

        if reader.fieldnames is None:
            raise ValueError("CSV file is empty or has no header.")

        missing_columns = REQUIRED_COLUMNS - set(reader.fieldnames)

        if missing_columns:
            raise ValueError(
                f"Missing CSV columns: {sorted(missing_columns)}"
            )

        for line_number, row in enumerate(reader, start=2):
            try:
                message = row_to_message(row)
            except (ValueError, TypeError, KeyError) as error:
                raise ValueError(
                    f"Invalid data in CSV line {line_number}: {error}"
                ) from error

            batch.append(message)

            if len(batch) >= BATCH_SIZE:
                total_published += publish_readings(batch)
                print(f"Total published: {total_published}")
                batch.clear()

        if batch:
            total_published += publish_readings(batch)

    print("\nCSV publishing completed.")
    print(f"Total records published: {total_published}")


def main():
    try:
        publish_csv()
    finally:
        close_producer()


if __name__ == "__main__":
    main()
