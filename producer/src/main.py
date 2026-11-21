import json
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from src.generator import generate_batch, SIMULATED_INTERVAL_SECONDS
from src.data_quality import introduce_problem
from src.kafka_producer import (publish_readings, close_producer)


GENERATION_INTERVAL_SECONDS = 5

simulated_time = datetime.now(
    ZoneInfo("Africa/Cairo")
).replace(hour=6, minute=0, second=0, microsecond=0)

reading_counter = 0


def main():
    global simulated_time, reading_counter

    print("Energy Data Generator Started")
    print("Generating 6 readings every 5 seconds...\n")

    try:
        while True:
            readings = generate_batch(simulated_time)

            processed_readings = []

            for reading in readings:
                reading_counter += 1

                processed = introduce_problem(
                    reading,
                    reading_counter
                )

                processed_readings.append(processed)

            published_count = publish_readings( processed_readings)

            print(f"\nSimulated time: {simulated_time.isoformat()}")
            print(f"Batch readings: {len(processed_readings)}")
            print( f"Batch completed: {published_count} readings "f"published to energy_raw")


            simulated_time += timedelta(
                seconds=SIMULATED_INTERVAL_SECONDS
            )

            time.sleep(GENERATION_INTERVAL_SECONDS)

    except KeyboardInterrupt:
        print("\nEnergy Data Generator Stopped.")

    finally:
        close_producer()

if __name__ == "__main__":
    main()
