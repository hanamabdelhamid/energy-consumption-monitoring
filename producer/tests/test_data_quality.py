import unittest
from copy import deepcopy
from datetime import datetime
from zoneinfo import ZoneInfo

from src.devices import DEVICES
from src.generator import generate_reading
from src.data_quality import introduce_problem
from unittest.mock import patch

class TestDataQuality(unittest.TestCase):

    def setUp(self):
        self.reading = generate_reading(
            DEVICES[0],
            datetime(
                2026, 11, 21, 12, 0,
                tzinfo=ZoneInfo("Africa/Cairo")
            )
        )

    def test_non_twentieth_reading_remains_unchanged(self):
        original = deepcopy(self.reading)

        for number in [1, 2, 3, 19, 21, 39]:
            result = introduce_problem(self.reading, number)
            self.assertEqual(result, original)

    def test_every_twentieth_reading_is_invalid(self):
        invalid_reading = introduce_problem(self.reading, 20)

        self.assertNotEqual(invalid_reading, self.reading)

    def test_exact_five_percent_invalid_records(self):
        total_readings = 100
        invalid_count = 0

        for number in range(1, total_readings + 1):
            result = introduce_problem(self.reading, number)

            if result != self.reading:
                invalid_count += 1

        self.assertEqual(invalid_count, 5)

    def test_negative_power_problem_is_consistent(self):
        with patch(
            "src.data_quality.random.choice",
            return_value="negative_power"
        ):
            result = introduce_problem(self.reading, 20)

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

    def test_original_reading_is_not_modified(self):
        original = deepcopy(self.reading)

        introduce_problem(self.reading, 20)

        self.assertEqual(self.reading, original)


if __name__ == "__main__":
    unittest.main()
