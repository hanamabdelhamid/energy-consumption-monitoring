"""Generate illustrative energy readings and publish them to Kafka.

This is a development simulator, not a real electricity meter.
"""

from __future__ import annotations

import json
import logging
import os
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Any

from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)
LOGGER = logging.getLogger("energy-producer")

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
TOPIC = os.getenv("KAFKA_TOPIC", "energy_raw")
INTERVAL_SECONDS = max(1, int(os.getenv("GENERATOR_INTERVAL_SECONDS", "5")))
VOLTAGE_V = 220.0

# The power ranges are intentionally illustrative. Adjust them with the team.
DEVICES: list[dict[str, Any]] = [
    {
        "device_id": "AC_01",
        "device_type": "air_conditioner",
        "location": "HOME_01/Living Room",
        "flow_type": "consumption",
        "min_power_w": 900.0,
        "max_power_w": 1800.0,
    },
    {
        "device_id": "FRIDGE_01",
        "device_type": "refrigerator",
        "location": "HOME_01/Kitchen",
        "flow_type": "consumption",
        "min_power_w": 100.0,
        "max_power_w": 250.0,
    },
    {
        "device_id": "TV_01",
        "device_type": "tv",
        "location": "HOME_01/Living Room",
        "flow_type": "consumption",
        "min_power_w": 70.0,
        "max_power_w": 180.0,
    },
    {
        "device_id": "LIGHT_01",
        "device_type": "lights",
        "location": "HOME_01/Living Room",
        "flow_type": "consumption",
        "min_power_w": 30.0,
        "max_power_w": 120.0,
    },
    {
        "device_id": "PC_01",
        "device_type": "computer",
        "location": "HOME_01/Study Room",
        "flow_type": "consumption",
        "min_power_w": 100.0,
        "max_power_w": 300.0,
    },
    {
        "device_id": "SOLAR_01",
        "device_type": "solar_panel",
        "location": "HOME_01/Rooftop",
        "flow_type": "generation",
        "min_power_w": 0.0,
        "max_power_w": 1200.0,
    },
]


def utc_timestamp() -> str:
    """Return an ISO-8601 UTC timestamp with a Z suffix."""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace(
        "+00:00", "Z"
    )


def make_reading(device: dict[str, Any]) -> dict[str, Any]:
    """Create one reading for the preceding interval."""
    power_w = round(
        random.uniform(device["min_power_w"], device["max_power_w"]), 2
    )
    energy_kwh = round(power_w * INTERVAL_SECONDS / 3_600_000, 8)

    return {
        "schema_version": "1.0",
        "reading_id": str(uuid.uuid4()),
        "timestamp": utc_timestamp(),
        "device_id": device["device_id"],
        "device_type": device["device_type"],
        "location": device["location"],
        "flow_type": device["flow_type"],
        "power_w": power_w,
        "voltage_v": VOLTAGE_V,
        "current_a": round(power_w / VOLTAGE_V, 3) if VOLTAGE_V else None,
        "interval_seconds": INTERVAL_SECONDS,
        "energy_kwh": energy_kwh,
    }


def connect_producer() -> KafkaProducer:
    """Keep retrying until Kafka is available."""
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS.split(","),
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
                acks="all",
                retries=5,
                request_timeout_ms=30000,
                max_block_ms=30000,
            )
            LOGGER.info("Connected to Kafka at %s", BOOTSTRAP_SERVERS)
            return producer
        except (NoBrokersAvailable, KafkaError, OSError) as exc:
            LOGGER.warning("Kafka is not ready (%s). Retrying in 5 seconds...", exc)
            time.sleep(5)


def main() -> None:
    producer = connect_producer()
    LOGGER.info(
        "Publishing readings to topic '%s' every %s seconds",
        TOPIC,
        INTERVAL_SECONDS,
    )

    try:
        while True:
            cycle_started = time.monotonic()
            for device in DEVICES:
                reading = make_reading(device)
                try:
                    producer.send(TOPIC, value=reading).get(timeout=15)
                    LOGGER.info(
                        "Sent %s | %s | %.2f W | %.8f kWh",
                        reading["reading_id"],
                        reading["device_id"],
                        reading["power_w"],
                        reading["energy_kwh"],
                    )
                except KafkaError:
                    LOGGER.exception("Failed to publish reading for %s", device["device_id"])

            producer.flush(timeout=10)
            elapsed = time.monotonic() - cycle_started
            time.sleep(max(0, INTERVAL_SECONDS - elapsed))
    except KeyboardInterrupt:
        LOGGER.info("Stopping producer...")
    finally:
        producer.flush(timeout=10)
        producer.close(timeout=10)


if __name__ == "__main__":
    main()
