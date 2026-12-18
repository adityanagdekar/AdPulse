"""Explicit Spark integration checks using isolated synthetic test records."""

import sys
import unittest
import tempfile
from datetime import date, datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from adpulse.ingestion.profile_audience import profile_dataframe
from adpulse.ingestion.validation import validate_and_split
from adpulse.jobs.build_silver import write_day
from pyspark.sql import SparkSession
from pyspark.sql import types as T


class SparkProfileTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("adpulse-profile-tests")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
        cls.spark.sparkContext.setLogLevel("WARN")
        cls.schema = T.StructType([
            T.StructField("hour_start", T.TimestampType()),
            *[T.StructField(name, T.StringType()) for name in
              ["country", "state", "city", "venue_category"]],
            *[T.StructField(name, T.LongType()) for name in
              ["screens", "camera_windows", "dwell_capped_windows",
               "head_pose_index_windows", "gaze_pct_windows"]],
            *[T.StructField(name, T.DoubleType()) for name in
              ["face_count_mean", "dwell_capped_ms_mean", "head_pose_index_mean", "gaze_pct_mean"]],
            T.StructField("delivery_date", T.DateType()),
            T.StructField("extracted_at", T.TimestampType()),
            T.StructField("row_key", T.StringType()),
        ])

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def record(self, city="Example", **changes):
        record = dict(hour_start=datetime(2026, 6, 1, tzinfo=timezone.utc),
                      country="US", state="XX", city=city, venue_category="retail",
                      screens=1, camera_windows=10, dwell_capped_windows=8,
                      head_pose_index_windows=7, gaze_pct_windows=0,
                      face_count_mean=1.0, dwell_capped_ms_mean=2000.0,
                      head_pose_index_mean=0.5, gaze_pct_mean=None,
                      delivery_date=date(2026, 11, 11),
                      extracted_at=datetime(2026, 11, 11, tzinfo=timezone.utc),
                      row_key=f"2026-06-01 00:00:00|US|XX|{city or ''}|retail")
        record.update(changes)
        return record

    def test_duplicates_missing_gaze_support_and_invalid_records(self):
        base = self.record()
        rows = [base, dict(base), self.record(face_count_mean=2.0),
                self.record(city=None),
                self.record(city="Bad", face_count_mean=-1.0, gaze_pct_mean=0.5)]
        frame = self.spark.createDataFrame(rows, self.schema)
        report = profile_dataframe(frame)
        self.assertEqual(report["row_count"], 5)
        self.assertEqual(report["exact_duplicate_extra_rows"], 1)
        self.assertEqual(report["conflicting_key_groups"], 1)
        self.assertEqual(report["distinct_records_in_conflicting_groups"], 2)
        self.assertEqual(report["rows_with_rule_violations"], 1)
        self.assertEqual(report["rule_violation_counts"]["row_key_mismatch"], 0)
        self.assertEqual(report["null_counts"]["gaze_pct_mean"], 4)
        self.assertEqual(report["metric_support"]["head_pose_index_mean"]["weight_column"], "camera_windows")
        self.assertEqual(frame.count(), 5)

    def test_incompatible_schema_returns_report_without_semantic_checks(self):
        report = profile_dataframe(self.spark.range(2))
        self.assertEqual(report["row_count"], 2)
        self.assertIn("hour_start", report["missing_columns"])
        self.assertEqual(report["contract_checks_status"], "skipped_due_to_incompatible_schema")

    def test_empty_file_has_zero_counts(self):
        report = profile_dataframe(self.spark.createDataFrame([], self.schema))
        self.assertEqual(report["row_count"], 0)
        self.assertEqual(report["rows_with_rule_violations"], 0)
        self.assertEqual(report["conflicting_key_groups"], 0)

    def test_silver_split_preserves_missing_measurements_and_accounts_for_copies(self):
        """Keep valid NULLs, remove valid exact copies, and retain bad originals."""
        base = self.record(city=None)
        rows = [base, dict(base), self.record(city="Bad", face_count_mean=-1.0),
                self.record(city="Conflict"), self.record(city="Conflict", face_count_mean=2.0)]
        frame = self.spark.createDataFrame(rows, self.schema)
        accepted, rejected, counts = validate_and_split(frame)
        self.assertEqual(counts, dict(source_rows=5, accepted_rows=1,
                                     quarantined_rows=3, duplicate_extra_rows=1))
        row = accepted.first()
        self.assertIsNone(row.city)
        self.assertIsNone(row.gaze_pct_mean)
        self.assertEqual(row.camera_windows, 10)
        self.assertEqual(rejected.filter("array_contains(_validation_errors, 'conflicting_observation_key')").count(), 2)

    def test_silver_rejects_incompatible_schema(self):
        with self.assertRaisesRegex(ValueError, "Schema requires review"):
            validate_and_split(self.spark.range(1))

    def test_silver_outputs_round_trip_with_provenance(self):
        """Use isolated synthetic records to verify both Parquet outputs."""
        with tempfile.TemporaryDirectory() as directory:
            data_dir = Path(directory)
            source = data_dir / "synthetic.parquet"
            frame = self.spark.createDataFrame([self.record(city=None)], self.schema)
            result = write_day(self.spark, frame, source, "2026-06-01", "fixture-run",
                               "fixture-checksum", "fixture-contract", data_dir)
            self.assertEqual(result["counts"]["accepted_rows"], 1)
            self.assertEqual(result["counts"]["quarantined_rows"], 0)
            row = self.spark.read.parquet(result["silver_path"]).first()
            self.assertEqual(row._source_sha256, "fixture-checksum")
            self.assertEqual(row._pipeline_run_id, "fixture-run")
            self.assertIsNone(row.gaze_pct_mean)
            self.assertIn("city", row._unknown_location_fields)


if __name__ == "__main__":
    unittest.main()
