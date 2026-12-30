import csv
import tempfile
import unittest
from pathlib import Path

from pipeline.core import transform

HEADER = (
    "trip_id,service_date,route_id,scheduled_departure,actual_departure,"
    "scheduled_arrival,actual_arrival,passenger_count"
)
GOOD = {
    "trip_id": "T1",
    "service_date": "2025-01-15",
    "route_id": "R1",
    "scheduled_departure": "08:00",
    "actual_departure": "08:00",
    "scheduled_arrival": "08:30",
    "actual_arrival": "08:30",
    "passenger_count": "5",
}


def run(*overrides: dict) -> tuple[list[dict], list[dict], list[dict]]:
    """Run the pipeline on GOOD rows with overrides; return silver, rejected, gold."""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        rows = [",".join({**GOOD, **o}[c] for c in HEADER.split(",")) for o in overrides]
        (root / "in.csv").write_text("\n".join([HEADER, *rows]) + "\n", encoding="utf-8")
        transform(root / "in.csv", root / "out")
        results = []
        for name in ("silver/trips.csv", "silver/rejected.csv", "gold/route_service_daily.csv"):
            with (root / "out" / name).open(newline="", encoding="utf-8") as handle:
                results.append(list(csv.DictReader(handle)))
    return tuple(results)


class RuleTests(unittest.TestCase):
    def test_on_time_boundary_is_five_minutes_inclusive(self) -> None:
        silver, _, gold = run(
            {"trip_id": "A", "actual_arrival": "08:35"},
            {"trip_id": "B", "actual_arrival": "08:36"},
        )
        self.assertEqual([row["on_time"] for row in silver], ["True", "False"])
        self.assertEqual(gold[0]["on_time_percentage"], "50.0")

    def test_departure_delayed_past_midnight(self) -> None:
        silver, _, _ = run(
            {
                "scheduled_departure": "23:50",
                "actual_departure": "00:05",
                "scheduled_arrival": "00:10",
                "actual_arrival": "00:25",
            }
        )
        self.assertEqual(silver[0]["arrival_delay_minutes"], "15")

    def test_early_arrival_before_midnight(self) -> None:
        silver, _, _ = run(
            {
                "scheduled_departure": "23:00",
                "actual_departure": "22:55",
                "scheduled_arrival": "00:05",
                "actual_arrival": "23:58",
            }
        )
        self.assertEqual(silver[0]["arrival_delay_minutes"], "-7")

    def test_malformed_values_are_quarantined_not_crashing(self) -> None:
        cases = {
            "service_date": ["20250115", "2025-02-30"],
            "actual_arrival": ["8:30", "24:00", "08:30+01:00"],
            "passenger_count": ["-1", "1.5", "many"],
            "route_id": [""],
        }
        for column, values in cases.items():
            for value in values:
                with self.subTest(column=column, value=value):
                    silver, rejected, gold = run({column: value})
                    self.assertEqual((silver, gold), ([], []))
                    self.assertEqual(len(rejected), 1)
                    self.assertEqual(rejected[0]["source_row"], "2")
                    self.assertEqual(rejected[0][column], value)

    def test_valid_row_survives_an_earlier_invalid_row_with_same_id(self) -> None:
        silver, rejected, _ = run({"passenger_count": "-1"}, {}, {})
        self.assertEqual(len(silver), 1)
        self.assertEqual(rejected[-1]["reason"], "duplicate trip_id")

    def test_missing_column_fails_the_batch(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            source = Path(temporary) / "in.csv"
            source.write_text("trip_id,service_date\nT1,2025-01-15\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "missing required columns"):
                transform(source, Path(temporary) / "out")


if __name__ == "__main__":
    unittest.main()
