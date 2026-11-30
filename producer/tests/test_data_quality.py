
import unittest
from copy import deepcopy
from datetime import datetime
from zoneinfo import ZoneInfo
from unittest.mock import patch

from src.devices import DEVICES
from src.generator import generate_reading
from src.data_quality import introduce_problem


class TestDataQuality(unittest.TestCase):

    def setUp(self):
        self.reading = generate_reading(
            DEVICES[0],
            datetime(
                2026, 11, 21, 12, 0,
                tzinfo=ZoneInfo("Africa/Cairo")
            )
        )

    def test_non_problematic_readings_remain_unchanged(self):
        original = deepcopy(self.reading)

        for number in [1, 2, 3, 4, 6, 7, 8, 9, 11, 14]:
            result = introduce_problem(self.reading, number)
            self.assertEqual(result, original)

    def test_exact_twenty_percent_invalid_records(self):
        invalid_count = 0

        for number in range(1, 101):
            result = introduce_problem(self.reading, number)

            if result != self.reading:
                invalid_count += 1

        self.assertEqual(invalid_count, 20)

    def test_exact_ten_percent_energy_errors(self):
        energy_error_count = 0

        with patch(
            "src.data_quality.random.choice",
            return_value="invalid_flow_type"
        ):
            for number in range(1, 101):
                result = introduce_problem(self.reading, number)

                if result["energy_kwh"] != self.reading["energy_kwh"]:
                    energy_error_count += 1

                    changed_fields = {
                        key for key in self.reading
                        if result[key] != self.reading[key]
                    }

                    self.assertEqual(changed_fields, {"energy_kwh"})

                    self.assertIsInstance(
                        result["energy_kwh"], (int, float)
                    )
                    self.assertGreaterEqual(result["energy_kwh"], 0)

                    difference = abs(
                        result["energy_kwh"] - self.reading["energy_kwh"]
                    )
                    self.assertGreater(difference, 0.0001)

        self.assertEqual(energy_error_count, 10)

    def test_exact_ten_percent_other_errors(self):
        other_error_count = 0

        with patch(
            "src.data_quality.random.choice",
            return_value="wrong_timestamp_type"
        ):
            for number in range(1, 101):
                result = introduce_problem(self.reading, number)

                if result["timestamp"] != self.reading["timestamp"]:
                    other_error_count += 1
                    self.assertEqual(result["timestamp"], 12345)

        self.assertEqual(other_error_count, 10)

    def test_negative_power_problem_is_consistent(self):
        with patch(
            "src.data_quality.random.choice",
            return_value="negative_power"
        ):
            result = introduce_problem(self.reading, 5)

        self.assertEqual(result["power_w"], -100.0)

        expected_current = round(
            -100.0 / result["voltage_v"], 4
        )
        self.assertEqual(result["current_a"], expected_current)

        expected_energy = round(
            (-100.0 * result["interval_seconds"]) / 3_600_000,
            8
        )
        self.assertEqual(result["energy_kwh"], expected_energy)

    def test_wrong_timestamp_type(self):
        with patch(
            "src.data_quality.random.choice",
            return_value="wrong_timestamp_type"
        ):
            result = introduce_problem(self.reading, 5)

        self.assertIsInstance(result["timestamp"], int)

    def test_original_reading_is_not_modified(self):
        original = deepcopy(self.reading)

        with patch(
            "src.data_quality.random.choice",
            return_value="missing_device_id"
        ):
            introduce_problem(self.reading, 5)

        self.assertEqual(self.reading, original)


if __name__ == "__main__":
    unittest.main()
