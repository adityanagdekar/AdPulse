"""Report safety tests that do not start Spark."""

import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from adpulse.ingestion.profile_audience import (
    RAW_DIRECTORY, sha256_file, validate_paths, write_report,
)


class ProfileReportTests(unittest.TestCase):
    def test_source_hash_does_not_change_file(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "input.parquet"
            content = b"synthetic bytes for checksum testing only"
            source.write_bytes(content)
            self.assertEqual(sha256_file(source), hashlib.sha256(content).hexdigest())
            self.assertEqual(source.read_bytes(), content)

    def test_report_cannot_overwrite_input_or_raw_data(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "input.parquet"
            source.write_bytes(b"test fixture")
            for destination in [source, RAW_DIRECTORY / "report.json"]:
                with self.subTest(destination=destination), self.assertRaises(ValueError):
                    validate_paths(source, destination)

    def test_invalid_report_does_not_replace_previous_report(self):
        with tempfile.TemporaryDirectory() as directory:
            destination = Path(directory) / "report.json"
            write_report({"row_count": 3}, destination)
            with self.assertRaises(ValueError):
                write_report({"bad": float("nan")}, destination)
            self.assertEqual(json.loads(destination.read_text()), {"row_count": 3})

    def test_rerun_replaces_report_without_leaving_temporary_files(self):
        with tempfile.TemporaryDirectory() as directory:
            destination = Path(directory) / "reports" / "report.json"
            write_report({"row_count": 3}, destination)
            write_report({"row_count": 4}, destination)
            self.assertEqual(json.loads(destination.read_text()), {"row_count": 4})
            self.assertEqual(list(destination.parent.iterdir()), [destination])


if __name__ == "__main__":
    unittest.main()
