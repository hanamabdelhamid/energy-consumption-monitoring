import random
import math
import uuid

from datetime import timezone

from src.devices import DEVICES

SIMULATED_INTERVAL_SECONDS = 300

def get_power(device, simulated_time):

    hour = simulated_time.hour
    minute = simulated_time.minute
    time_in_hours = hour + minute / 60

    device_type = device["device_type"]
    min_power = device["min_power_w"]
    max_power = device["max_power_w"]

    if device_type == "air_conditioner":
        if 11 <= time_in_hours < 18:
            return round(random.uniform(min_power, max_power), 2)
        elif 18 <= time_in_hours < 23:
            return round(random.uniform(min_power * 0.4, min_power * 0.7), 2)
        elif 7 <= time_in_hours < 11:
            return round(random.uniform(min_power * 0.3, min_power * 0.5), 2)
        
        return 0.0

    if device_type == "refrigerator":
        if random.random() < 0.7:
            return round(random.uniform(min_power, max_power), 2)
        
        return 0.0

    if device_type == "tv":
        if 17 <= time_in_hours < 23:
            return round(random.uniform(min_power, max_power), 2)
        elif 8 <= time_in_hours < 16 and random.random() < 0.15:
            return round(random.uniform(min_power, max_power), 2)
        
        return 0.0
    
    if device_type == "lights":
        if time_in_hours >= 18 or time_in_hours < 6:
            return round(random.uniform(min_power, max_power), 2)
        
        return 0.0

    if device_type == "computer":
        if 8 <= time_in_hours < 18:
            return round(random.uniform(min_power, max_power), 2)
        elif 18 <= time_in_hours < 23:
            return round(random.uniform(min_power * 0.3, min_power * 0.7), 2)
        
        return 0.0


    if device_type == "solar_panel":
        if time_in_hours < 6 or time_in_hours >= 18:
            return 0.0

        daylight_position = (time_in_hours - 6) / 12
        solar_intensity = math.sin(math.pi * daylight_position)

        weather_factor = random.uniform(0.75, 1.0)

        return round(max_power * solar_intensity * weather_factor, 2)

    return 0.0


def generate_reading(device, simulated_time):

    power_w = get_power(device, simulated_time)
    voltage_v = round(random.uniform(215, 225), 2)
    current_a = power_w / voltage_v if voltage_v > 0 else 0.0

    energy_kwh = (power_w * SIMULATED_INTERVAL_SECONDS) / 3600000

    timestamp_utc = simulated_time.astimezone(timezone.utc)

    reading = {
        "schema_version": "1.0",
        "reading_id": str(uuid.uuid4()),
        "timestamp": timestamp_utc.isoformat().replace("+00:00", "Z"),
        "device_id": device["device_id"],
        "device_type": device["device_type"],
        "location": device["location"],
        "flow_type": device["flow_type"],
        "power_w": round(power_w, 2),
        "voltage_v": voltage_v,
        "current_a": round(current_a, 4),
        "interval_seconds": SIMULATED_INTERVAL_SECONDS,
        "energy_kwh": round(energy_kwh, 8)
    }

    return reading


def generate_batch(simulated_time):
    readings = []

    for device in DEVICES:
        reading = generate_reading(device, simulated_time)
        readings.append(reading)

    return readings

