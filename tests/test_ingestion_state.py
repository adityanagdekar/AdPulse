"""Exercise tracking, safe retries, and failures without starting Spark."""

import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from adpulse.ingestion.manifest import load_manifest, output_inventory, outputs_match, save_manifest
from adpulse.ingestion.profile_audience import sha256_file
from adpulse.jobs.build_silver import PROJECT_ROOT, pipeline_fingerprint, run_ingestion


class IngestionStateTests(unittest.TestCase):
    def setUp(self):
        """Build isolated fake bytes for state tests; these are not audience data."""
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.data = Path(self.temp.name)
        self.source = (self.data / "raw/source.parquet").resolve()
        self.source.parent.mkdir()
        self.source.write_bytes(b"synthetic IO fixture, not valid Parquet")
        self.path = self.data / "state/ingestion_manifest.json"

    def active_state(self):
        """Create a previously committed day to test reuse and failure isolation."""
        record = {"status": "succeeded", "source_path": str(self.source),
                  "source_sha256": sha256_file(self.source),
                  "contract_sha256": sha256_file(PROJECT_ROOT / "docs/DATASET.md"),
                  "pipeline_sha256": pipeline_fingerprint(), "counts": {"accepted_rows": 1},
                  "delivery_date": "2026-11-11"}
        for name in ["silver", "quarantine"]:
            path = self.data / name / "old-run"
            path.mkdir(parents=True)
            (path / "_SUCCESS").touch()
            (path / "part.parquet").write_bytes(b"synthetic committed output")
            record[name + "_path"] = str(path)
            record[name + "_inventory"] = output_inventory(path)
        state = {"format_version": 1, "runs": {"old": record},
                 "active_days": {"2026-06-01": "old"}}
        save_manifest(self.path, state)
        return state

    def test_malformed_state_is_not_silently_reset(self):
        self.path.parent.mkdir(parents=True)
        self.path.write_text('{"format_version": 99}')
        with self.assertRaises(ValueError):
            load_manifest(self.path)

    def test_output_corruption_prevents_skip(self):
        record = self.active_state()["runs"]["old"]
        self.assertTrue(outputs_match(record))
        (Path(record["silver_path"]) / "part.parquet").write_bytes(b"changed")
        self.assertFalse(outputs_match(record))

    def test_unchanged_success_skips_without_starting_spark(self):
        self.active_state()
        with patch("pyspark.sql.SparkSession.builder", new=Mock()) as builder:
            result = run_ingestion(self.source, "2026-06-01", data_dir=self.data)
            self.assertEqual(result["status"], "skipped")
            builder.master.assert_not_called()
        self.assertEqual(len(load_manifest(self.path)["runs"]), 1)

    def test_changed_source_requires_explicit_replacement(self):
        self.active_state()
        self.source.write_bytes(b"different source version")
        with self.assertRaisesRegex(ValueError, "--replace"):
            run_ingestion(self.source, "2026-06-01", data_dir=self.data)

    def test_failed_rebuild_keeps_previous_active_day(self):
        self.active_state()
        builder = Mock()
        builder.master.return_value.appName.return_value.config.return_value.getOrCreate.side_effect = RuntimeError("simulated startup failure")
        with patch("pyspark.sql.SparkSession.builder", new=builder):
            with self.assertRaisesRegex(RuntimeError, "simulated"):
                run_ingestion(self.source, "2026-06-01", rebuild=True, data_dir=self.data)
        state = load_manifest(self.path)
        self.assertEqual(state["active_days"]["2026-06-01"], "old")
        self.assertEqual(sorted(r["status"] for r in state["runs"].values()), ["failed", "succeeded"])
        self.assertEqual(self.source.read_bytes(), b"synthetic IO fixture, not valid Parquet")

    def test_partial_output_failure_never_publishes_attempt(self):
        """A failed attempt may leave files but must not become the active day."""
        self.active_state()
        builder = Mock()
        fake_spark = builder.master.return_value.appName.return_value.config.return_value.getOrCreate.return_value

        def partial_write(*args, **kwargs):
            partial = self.data / "silver/partial-attempt"
            partial.mkdir(parents=True)
            (partial / "part.parquet").write_bytes(b"incomplete synthetic output")
            raise RuntimeError("simulated output verification failure")

        with patch("pyspark.sql.SparkSession.builder", new=builder), patch(
                "adpulse.jobs.build_silver.write_day", side_effect=partial_write):
            with self.assertRaisesRegex(RuntimeError, "verification"):
                run_ingestion(self.source, "2026-06-01", rebuild=True, data_dir=self.data)
        state = load_manifest(self.path)
        self.assertEqual(state["active_days"]["2026-06-01"], "old")
        self.assertEqual(sum(r["status"] == "failed" for r in state["runs"].values()), 1)
        fake_spark.stop.assert_called_once()


if __name__ == "__main__":
    unittest.main()
