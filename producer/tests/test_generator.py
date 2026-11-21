import unittest
from datetime import datetime
from zoneinfo import ZoneInfo

from src.devices import DEVICES
from src.generator import (
    generate_batch,
    generate_reading,
    get_power,
    SIMULATED_INTERVAL_SECONDS
)


class TestGenerator(unittest.TestCase):

    def setUp(self):
        self.simulated_time = datetime(
            2026, 11, 21, 12, 0,
            tzinfo=ZoneInfo("Africa/Cairo")
        )

    def test_batch_contains_six_readings(self):
        readings = generate_batch(self.simulated_time)

        self.assertEqual(len(readings), 6)

    def test_batch_contains_all_devices(self):
        readings = generate_batch(self.simulated_time)

        expected_ids = {
            device["device_id"] for device in DEVICES
        }

        actual_ids = {
            reading["device_id"] for reading in readings
        }

        self.assertEqual(actual_ids, expected_ids)

    def test_reading_contains_required_fields(self):
        reading = generate_reading(
            DEVICES[0],
            self.simulated_time
        )

        required_fields = [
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
            "energy_kwh"
        ]

        for field in required_fields:
            self.assertIn(field, reading)

    def test_interval_is_300_seconds(self):
        readings = generate_batch(self.simulated_time)

        for reading in readings:
            self.assertEqual(
                reading["interval_seconds"],
                SIMULATED_INTERVAL_SECONDS
            )

    def test_energy_calculation(self):
        readings = generate_batch(self.simulated_time)

        for reading in readings:
            expected_energy = (
                reading["power_w"] * reading["interval_seconds"]
            ) / 3_600_000

            self.assertAlmostEqual(
                reading["energy_kwh"],
                expected_energy,
                places=7
            )

    def test_current_calculation(self):
        readings = generate_batch(self.simulated_time)

        for reading in readings:
            expected_current = (
                reading["power_w"] / reading["voltage_v"]
            )

            self.assertAlmostEqual(
                reading["current_a"],
                expected_current,
                places=4
            )

    def test_voltage_is_in_expected_range(self):
        readings = generate_batch(self.simulated_time)

        for reading in readings:
            self.assertGreaterEqual(reading["voltage_v"], 215)
            self.assertLessEqual(reading["voltage_v"], 225)

    def test_timestamp_is_utc(self):
        readings = generate_batch(self.simulated_time)

        for reading in readings:
            self.assertTrue(reading["timestamp"].endswith("Z"))

    def test_solar_is_zero_at_night(self):
        solar = next(
            device for device in DEVICES
            if device["device_type"] == "solar_panel"
        )

        night_time = datetime(
            2026, 11, 21, 2, 0,
            tzinfo=ZoneInfo("Africa/Cairo")
        )

        self.assertEqual(get_power(solar, night_time), 0.0)

    def test_solar_generates_during_daylight(self):
        solar = next(
            device for device in DEVICES
            if device["device_type"] == "solar_panel"
        )

        midday = datetime(
            2026, 11, 21, 12, 0,
            tzinfo=ZoneInfo("Africa/Cairo")
        )

        power = get_power(solar, midday)

        self.assertGreater(power, 0)
        self.assertLessEqual(power, solar["max_power_w"])

    def test_lights_are_off_during_day(self):
        lights = next(
            device for device in DEVICES
            if device["device_type"] == "lights"
        )

        daytime = datetime(
            2026, 11, 21, 12, 0,
            tzinfo=ZoneInfo("Africa/Cairo")
        )

        self.assertEqual(get_power(lights, daytime), 0.0)

    def test_lights_are_on_at_night(self):
        lights = next(
            device for device in DEVICES
            if device["device_type"] == "lights"
        )

        nighttime = datetime(
            2026, 11, 21, 22, 0,
            tzinfo=ZoneInfo("Africa/Cairo")
        )

        power = get_power(lights, nighttime)

        self.assertGreaterEqual(power, lights["min_power_w"])
        self.assertLessEqual(power, lights["max_power_w"])


if __name__ == "__main__":
    unittest.main()
