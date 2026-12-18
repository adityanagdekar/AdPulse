"""Gold publication preconditions and reruns; no Spark JVM is started."""

import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from adpulse.ingestion.manifest import load_manifest, output_inventory, save_manifest
from adpulse.ingestion.profile_audience import sha256_file
from adpulse.jobs.build_gold import PROJECT_ROOT, gold_fingerprint, run_gold


class GoldStateTests(unittest.TestCase):
    def setUp(self):
        """Fake IO bytes exercise metadata paths, not Parquet parsing."""
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.data = Path(self.temp.name)
        self.silver = self.data / "silver/fixture"
        self.silver.mkdir(parents=True)
        (self.silver / "_SUCCESS").touch()
        (self.silver / "part.parquet").write_bytes(b"synthetic metadata fixture")
        self.upstream = {"status": "succeeded", "silver_path": str(self.silver),
                         "silver_inventory": output_inventory(self.silver),
                         "contract_sha256": sha256_file(PROJECT_ROOT / "docs/DATASET.md"),
                         "delivery_date": "2026-11-11", "counts": {"accepted_rows": 1}}
        self.silver_manifest = self.data / "state/ingestion_manifest.json"
        self.gold_manifest = self.data / "state/gold_manifest.json"

    def publish_silver(self):
        """Establish an approved source version without executing Spark."""
        save_manifest(self.silver_manifest, {"format_version": 1, "runs": {"silver-id": self.upstream},
                                             "active_days": {"2026-06-01": "silver-id"}})

    def test_requires_active_silver(self):
        with self.assertRaisesRegex(ValueError, "No successfully published Silver"):
            run_gold("2026-06-01", data_dir=self.data)

    def test_rejects_corrupted_silver(self):
        self.publish_silver()
        (self.silver / "part.parquet").write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "Silver files changed"):
            run_gold("2026-06-01", data_dir=self.data)

    def test_unchanged_gold_skips_without_spark(self):
        self.publish_silver()
        output = self.data / "gold/fixture"
        output.mkdir(parents=True)
        (output / "_SUCCESS").touch()
        (output / "part.parquet").write_bytes(b"synthetic gold")
        record = {"status": "succeeded", "silver_run_id": "silver-id",
                  "silver_inventory": self.upstream["silver_inventory"],
                  "contract_sha256": self.upstream["contract_sha256"],
                  "gold_pipeline_sha256": gold_fingerprint(), "gold_path": str(output),
                  "gold_inventory": output_inventory(output), "verification": {"status": "passed"}}
        save_manifest(self.gold_manifest, {"format_version": 1, "runs": {"gold-id": record},
                                           "active_days": {"2026-06-01": "gold-id"}})
        with patch("pyspark.sql.SparkSession.builder", new=Mock()) as builder:
            result = run_gold("2026-06-01", data_dir=self.data)
            self.assertEqual(result["status"], "skipped")
            builder.master.assert_not_called()

    def test_failure_does_not_publish(self):
        self.publish_silver()
        builder = Mock()
        builder.master.return_value.appName.return_value.config.return_value.getOrCreate.side_effect = RuntimeError("synthetic failure")
        with patch("pyspark.sql.SparkSession.builder", new=builder):
            with self.assertRaisesRegex(RuntimeError, "synthetic failure"):
                run_gold("2026-06-01", data_dir=self.data)
        state = load_manifest(self.gold_manifest)
        self.assertEqual(state["active_days"], {})
        self.assertEqual([r["status"] for r in state["runs"].values()], ["failed"])


if __name__ == "__main__":
    unittest.main()
