"""Hand-calculated synthetic examples for daily Gold analytics; starts Spark."""

import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from adpulse.jobs.build_gold import daily_summary, verify_summary
from pyspark.sql import SparkSession, functions as F


class GoldSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        """Use a real local Spark engine against small explicit-schema fixtures."""
        cls.spark = (SparkSession.builder.master("local[2]").appName("adpulse-gold-tests")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
        cls.spark.sparkContext.setLogLevel("WARN")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def fixture(self):
        """Two unequal-weight hours plus an unknown-city group with no gaze."""
        schema = ("hour_start timestamp, country string, state string, city string, venue_category string, "
                  "screens long, camera_windows long, dwell_capped_windows long, head_pose_index_windows long, "
                  "gaze_pct_windows long, head_pose_index_mean double, dwell_capped_ms_mean double, gaze_pct_mean double")
        rows = [
            (datetime(2026, 6, 1, 0, tzinfo=timezone.utc), "US", "XX", "Example", "retail", 1, 10, 2, 5, 2, 0.9, 1000.0, 0.5),
            (datetime(2026, 6, 1, 1, tzinfo=timezone.utc), "US", "XX", "Example", "retail", 2, 90, 18, 60, 8, 0.3, 3000.0, 0.25),
            (datetime(2026, 6, 1, 2, tzinfo=timezone.utc), "US", "XX", None, "outdoor", 1, 5, 0, 0, 0, 0.0, None, None),
        ]
        return self.spark.createDataFrame(rows, schema)

    def test_weighted_means_and_support_match_hand_calculation(self):
        """An unweighted attention average of .6 would be wrong; expect .36."""
        gold = daily_summary(self.fixture())
        row = gold.filter("city = 'Example'").first()
        self.assertAlmostEqual(row.attention_mean, 0.36)
        self.assertAlmostEqual(row.dwell_ms_mean, 2800.0)
        self.assertAlmostEqual(row.gaze_share_mean, 0.3)
        self.assertEqual((row.attention_windows, row.dwell_windows, row.gaze_windows), (100, 20, 10))
        self.assertEqual(row.head_pose_index_windows, 65)
        self.assertAlmostEqual(row.dwell_window_coverage, 0.2)
        self.assertAlmostEqual(row.gaze_window_coverage, 0.1)
        self.assertEqual((row.source_row_count, row.observed_hour_count, row.screen_hours), (2, 2, 3))
        self.assertEqual(verify_summary(self.fixture(), gold)["gold_rows"], 2)

    def test_unmeasured_stays_null_and_unknown_geography_is_retained(self):
        row = daily_summary(self.fixture()).filter("city IS NULL").first()
        self.assertIsNone(row.dwell_ms_mean)
        self.assertIsNone(row.gaze_share_mean)
        self.assertEqual(row.gaze_windows, 0)
        self.assertEqual(row.attention_mean, 0.0)

    def test_missing_mean_excludes_its_weight(self):
        frame = self.fixture().withColumn("gaze_pct_mean", F.lit(None).cast("double"))
        row = daily_summary(frame).filter("city = 'Example'").first()
        self.assertIsNone(row.gaze_share_mean)
        self.assertEqual(row.gaze_windows, 0)
        self.assertEqual(row.gaze_pct_windows, 10)

    def test_reference_detects_wrong_value_and_missing_group(self):
        frame = self.fixture()
        gold = daily_summary(frame)
        for corrupted in [gold.withColumn("attention_mean", F.lit(0.99)),
                          gold.filter("city IS NOT NULL"),
                          gold.withColumn("attention_windows", F.col("attention_windows") + 1),
                          gold.fillna({"gaze_share_mean": 0.0})]:
            with self.assertRaisesRegex(RuntimeError, "reconcile"):
                verify_summary(frame, corrupted)

    def test_parquet_round_trip_reconciles(self):
        with tempfile.TemporaryDirectory() as directory:
            frame = self.fixture()
            daily_summary(frame).write.parquet(str(Path(directory) / "gold"))
            restored = self.spark.read.parquet(str(Path(directory) / "gold"))
            self.assertEqual(verify_summary(frame, restored)["silver_rows"], 3)


if __name__ == "__main__":
    unittest.main()
