import random
from copy import deepcopy


def introduce_problem(reading, reading_number):
    modified_reading = deepcopy(reading)

    position = reading_number % 10

    if position == 0:
        expected_energy = (
            float(modified_reading["power_w"])
            * modified_reading["interval_seconds"]
        ) / 3600000

        modified_reading["energy_kwh"] = round(
            expected_energy + 0.01, 8
        )

        return modified_reading

    if position != 5:
        return modified_reading

    problem_type = random.choice([
        "missing_device_id",
        "negative_power",
        "wrong_timestamp_type",
        "wrong_power_type",
        "invalid_flow_type"
    ])

    if problem_type == "missing_device_id":
        del modified_reading["device_id"]

    elif problem_type == "negative_power":
        negative_power = -100.0
        voltage = modified_reading["voltage_v"]
        interval = modified_reading["interval_seconds"]

        modified_reading["power_w"] = negative_power
        modified_reading["current_a"] = round(
            negative_power / voltage, 4
        )
        modified_reading["energy_kwh"] = round(
            (negative_power * interval) / 3600000, 8
        )

    elif problem_type == "wrong_timestamp_type":
        modified_reading["timestamp"] = 12345

    elif problem_type == "wrong_power_type":
        modified_reading["power_w"] = "high"

    elif problem_type == "invalid_flow_type":
        modified_reading["flow_type"] = "unknown"

    return modified_reading
