"""Local ingestion history and the authoritative pointer to each Silver day."""

import fcntl
import json
from contextlib import contextmanager
from pathlib import Path

from .profile_audience import sha256_file, write_report


@contextmanager
def manifest_lock(path: Path):
    """Allow only one local ingestion writer, releasing the lock on any exit.

    Holding this lock across the entire job prevents concurrent runs from both
    publishing different versions of one day. The operating system releases it
    if the process crashes; a leftover lock file does not mean the lock is held.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.with_suffix(".lock").open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def load_manifest(path: Path) -> dict:
    """Read processing history, or create an empty in-memory manifest.

    A malformed existing manifest is an error; silently resetting it would lose
    the authoritative record of which outputs are approved for readers.
    """
    if not path.exists():
        return {"format_version": 1, "runs": {}, "active_days": {}}
    data = json.loads(path.read_text())
    if data.get("format_version") != 1 or not isinstance(data.get("runs"), dict) or not isinstance(data.get("active_days"), dict):
        raise ValueError("Unsupported or malformed ingestion manifest")
    # Active pointers must never refer to a missing or unsuccessful attempt.
    for run_id in data["active_days"].values():
        if not isinstance(run_id, str) or data["runs"].get(run_id, {}).get("status") != "succeeded":
            raise ValueError("Active day points to an absent or unsuccessful run")
    return data


def save_manifest(path: Path, data: dict) -> None:
    """Atomically publish history and day pointers as one JSON document."""
    write_report(data, path)


def output_inventory(directory: Path) -> dict:
    """Fingerprint committed Parquet files so retries can detect damaged outputs."""
    if not (directory / "_SUCCESS").is_file():
        raise ValueError(f"Output has no Spark completion marker: {directory}")
    files = sorted(directory.rglob("*.parquet"))
    if not files:
        raise ValueError(f"Output contains no Parquet files: {directory}")
    return {str(file.relative_to(directory)): sha256_file(file) for file in files}


def outputs_match(record: dict) -> bool:
    """Skip only when both recorded outputs still match their successful hashes."""
    try:
        return all(output_inventory(Path(record[name + "_path"])) == record[name + "_inventory"]
                   for name in ["silver", "quarantine"])
    except (OSError, ValueError, KeyError):
        return False
