import os
import json
from kafka import KafkaProducer


KAFKA_BOOTSTRAP_SERVERS = os.getenv( "KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
KAFKA_TOPIC = os.getenv( "KAFKA_TOPIC","energy_raw")

_producer = None

def get_producer():
    global _producer

    if _producer is None:
        _producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            acks="all",retries=10, linger_ms=10)
        print( f"Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
    return _producer


def publish_readings(processed_readings):

    if not processed_readings:
        print("No readings to publish.")
        return 0

    producer = get_producer()
    futures = []

    try:
        for reading in processed_readings:

            message_key = (reading.get("device_id")or reading.get("reading_id"))
            key_bytes = (message_key.encode("utf-8")if message_key else None)
            future = producer.send(KAFKA_TOPIC,key=key_bytes,value=reading)

            futures.append(future)


        for future in futures:
            future.get(timeout=30)
        producer.flush(timeout=30)

        print( f"Successfully published {len(futures)} " f"readings to {KAFKA_TOPIC}")
        return len(futures)

    except Exception:
        print("ERROR: Failed to publish readings to Kafka.")
        raise


def close_producer():
    global _producer

    if _producer is not None:
        _producer.flush(timeout=30)
        _producer.close(timeout=30)
        _producer = None
        print("Kafka producer connection closed.")