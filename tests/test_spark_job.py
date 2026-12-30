"""Runs the PySpark job on a local Spark session. Skipped when pyspark is not installed."""

import csv
import importlib.util
import os
import sys
import tempfile
import unittest
from pathlib import Path

from pipeline.core import transform

ROOT = Path(__file__).resolve().parents[1]
HAS_SPARK = importlib.util.find_spec("pyspark") is not None


@unittest.skipUnless(HAS_SPARK, "pyspark is not installed")
class SparkJobTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        from pyspark.sql import SparkSession

        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("silver-test")
            .config("spark.sql.ansi.enabled", "true")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_spark_job_agrees_with_local_runner(self) -> None:
        from jobs.silver_transform import transform as spark_transform

        sample = (ROOT / "data" / "sample" / "trips.csv").read_text(encoding="utf-8")
        extra = [
            "T001,2025-01-15,R1,08:00,08:02,08:30,08:34,12",  # duplicate
            "B001,2025-02-30,R1,08:00,08:02,08:30,08:34,12",  # impossible date
            "B002,2025-01-15,R1,08:00,08:02,08:30,8:34,12",  # malformed time
            "B003,2025-01-15,R1,08:00,08:02,08:30,08:34,many",  # not a number
            "B004,2025-01-15,R1,08:00,08:02,08:30,08:34,-2",
            "B004,2025-01-15,R1,08:00,08:02,08:30,08:34,2",  # valid after invalid
            "N001,2025-01-15,N1,23:50,00:05,00:10,00:25,4",  # across midnight
        ]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "trips.csv"
            source.write_text(sample + "\n".join(["", *extra, ""]), encoding="utf-8")
            source.write_text(source.read_text(encoding="utf-8").replace("\n\n", "\n"), encoding="utf-8")
            transform(source, root / "out")
            with (root / "out" / "silver" / "trips.csv").open(newline="", encoding="utf-8") as handle:
                local = {row["trip_id"]: int(row["arrival_delay_minutes"]) for row in csv.DictReader(handle)}
            with source.open(newline="", encoding="utf-8") as handle:
                rows = list(csv.DictReader(handle))

        frame = self.spark.createDataFrame(rows)
        valid, rejected = spark_transform(frame)
        self.assertEqual({r.trip_id: r.arrival_delay_minutes for r in valid.collect()}, local)
        self.assertEqual(rejected.count(), len(rows) - len(local))


if __name__ == "__main__":
    unittest.main()
