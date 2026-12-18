"""Build one historical audience day with validation and tracked publication."""

import argparse
import copy
import hashlib
import json
import logging
import sys
import uuid
from datetime import date, datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[3]
if __package__ in (None, ""):
    sys.path.insert(0, str(PROJECT_ROOT / "src"))

from adpulse.ingestion.manifest import (
    load_manifest, manifest_lock, output_inventory, outputs_match, save_manifest,
)
from adpulse.ingestion.profile_audience import sha256_file
from adpulse.ingestion.validation import KEY, schema_findings, validate_and_split

DATA_DIRECTORY = PROJECT_ROOT / "data"
KNOWN_VENUES = {"entertainment", "government", "health_beauty", "office_buildings",
                "outdoor", "point_care", "residential", "retail", "transit"}


def utc_now() -> str:
    """Record operational timestamps independently of historical observation time."""
    return datetime.now(timezone.utc).isoformat()


def pipeline_fingerprint() -> str:
    """Detect implementation changes so old results are not silently reused."""
    modules = [Path(__file__), PROJECT_ROOT / "src/adpulse/ingestion/validation.py",
               PROJECT_ROOT / "src/adpulse/ingestion/manifest.py",
               PROJECT_ROOT / "src/adpulse/ingestion/profile_audience.py"]
    return hashlib.sha256("".join(sha256_file(p) for p in modules).encode()).hexdigest()


def write_day(spark, frame, source: Path, day: str, run_id: str,
              checksum: str, contract_hash: str, data_dir: Path,
              previous_delivery: str | None = None) -> dict:
    """Validate a complete source day and verify new, unpublished outputs.

    Source measurements are never cast, filled, or averaged here. Only validation
    metadata and provenance are appended. Publication happens later in the manifest.
    """
    from pyspark.sql import functions as F

    missing, extra, types = schema_findings(frame)
    if missing or extra or types:
        raise ValueError(f"Schema requires review: missing={missing}, extra={extra}, types={types}")
    if frame.count() == 0:
        raise ValueError("An empty file cannot establish a source delivery")
    # Reject a mixed-day file instead of silently filtering away other dates.
    # Null hours remain available for row-level quarantine.
    days = [str(r[0]) for r in frame.select(F.to_date("hour_start")).distinct().collect() if r[0] is not None]
    if days != [day]:
        raise ValueError(f"Expected observation day {day}; found {days}")
    deliveries = [str(r[0]) for r in frame.select("delivery_date").distinct().collect() if r[0] is not None]
    if len(deliveries) != 1:
        raise ValueError(f"Expected one non-null source delivery; found {deliveries}")
    delivery = deliveries[0]
    if previous_delivery and delivery < previous_delivery:
        raise ValueError("Refusing to replace a day with an older source delivery")
    unknown = frame.filter(F.col("venue_category").isNotNull() & ~F.col("venue_category").isin(sorted(KNOWN_VENUES)))
    if unknown.limit(1).count():
        raise ValueError("New venue category requires review before Silver publication")

    accepted, quarantined, counts = validate_and_split(frame)
    ingested_at = datetime.now(timezone.utc)

    def with_provenance(records):
        """Attach traceability and unknown-location flags without changing values."""
        unknown_fields = F.array_compact(F.array(*[
            F.when(F.col(name).isNull(), F.lit(name)) for name in KEY[1:]
        ]))
        return (records.withColumn("_source_filename", F.lit(source.name))
                .withColumn("_source_path", F.lit(str(source)))
                .withColumn("_source_sha256", F.lit(checksum))
                .withColumn("_source_delivery_date", F.lit(delivery).cast("date"))
                .withColumn("_source_repository_revision", F.lit(None).cast("string"))
                .withColumn("_contract_sha256", F.lit(contract_hash))
                .withColumn("_pipeline_run_id", F.lit(run_id))
                .withColumn("_ingested_at_utc", F.lit(ingested_at))
                .withColumn("_unknown_location_fields", unknown_fields))

    result = {"delivery_date": delivery, "counts": counts}
    # Each attempt writes immutable, separate directories. Failed attempts are
    # unreferenced; they cannot replace the last successfully published day.
    for name, records, layer in [("silver", accepted, "silver"),
                                  ("quarantine", quarantined, "quarantine")]:
        path = (data_dir / layer / "audience" / f"observation_date={day}" / f"run_id={run_id}").resolve()
        with_provenance(records).write.mode("errorifexists").parquet(str(path))
        stored = spark.read.parquet(str(path))
        if stored.count() != counts["accepted_rows" if name == "silver" else "quarantined_rows"]:
            raise RuntimeError(f"{name} output count mismatch")
        # Compare source columns after round-trip writing, including NULL values.
        original_columns = records.columns
        restored = stored.select(*original_columns)
        if restored.exceptAll(records).limit(1).count() or records.exceptAll(restored).limit(1).count():
            raise RuntimeError(f"{name} original values changed during writing")
        result[name + "_path"] = str(path)
        result[name + "_inventory"] = output_inventory(path)
    return result


def run_ingestion(source: Path, day: str, rebuild: bool = False, replace: bool = False,
                  data_dir: Path = DATA_DIRECTORY) -> dict:
    """Track one attempt and publish both outputs only after successful checks.

    Identical active inputs skip Spark startup. Changed code/contracts require
    --rebuild; changed source files require explicit --replace approval.
    """
    source = source.resolve()
    contract = PROJECT_ROOT / "docs/DATASET.md"
    checksum, contract_hash = sha256_file(source), sha256_file(contract)
    implementation = pipeline_fingerprint()
    manifest_path = data_dir / "state" / "ingestion_manifest.json"
    with manifest_lock(manifest_path):
        state = load_manifest(manifest_path)
        active_id = state["active_days"].get(day)
        active = state["runs"].get(active_id) if active_id else None
        signature = {"source_sha256": checksum, "source_path": str(source),
                     "contract_sha256": contract_hash, "pipeline_sha256": implementation}
        if active:
            same_source = all(active.get(k) == signature[k] for k in ["source_sha256", "source_path"])
            same_signature = all(active.get(k) == value for k, value in signature.items())
            if same_signature and outputs_match(active) and not rebuild and not replace:
                return {"status": "skipped", "run_id": active_id, "counts": active["counts"]}
            if not same_source and not replace:
                raise ValueError("This day has a different approved source; review it and use --replace")
            if same_source and not (rebuild or replace):
                raise ValueError("Code, contract, or outputs changed; use --rebuild")

        run_id = uuid.uuid4().hex
        record = {**signature, "run_id": run_id, "observation_date": day,
                  "source_filename": source.name,
                  "source_relative_path": str(source.relative_to((data_dir / 'raw').resolve()))
                  if source.is_relative_to((data_dir / 'raw').resolve()) else None,
                  "status": "running", "started_at_utc": utc_now()}
        state["runs"][run_id] = record
        save_manifest(manifest_path, state)
        spark = None
        frame = None
        try:
            from pyspark.sql import SparkSession
            spark = (SparkSession.builder.master("local[2]").appName("adpulse-build-silver")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
            spark.sparkContext.setLogLevel("WARN")
            frame = spark.read.parquet(str(source)).cache()
            result = write_day(spark, frame, source, day, run_id, checksum, contract_hash,
                               data_dir, active.get("delivery_date") if active else None)
            frame.unpersist()
            frame = None
            spark.stop()
            spark = None
            if sha256_file(source) != checksum or sha256_file(contract) != contract_hash or pipeline_fingerprint() != implementation:
                raise RuntimeError("Source, contract, or implementation changed during processing")
            # A single atomic JSON replacement publishes both output paths and
            # marks success. Before this point readers continue using the old run.
            published = copy.deepcopy(state)
            published["runs"][run_id].update(result, status="succeeded", finished_at_utc=utc_now())
            published["active_days"][day] = run_id
            save_manifest(manifest_path, published)
            return published["runs"][run_id]
        except Exception as error:
            record.update(status="failed", error=f"{type(error).__name__}: {error}", finished_at_utc=utc_now())
            save_manifest(manifest_path, state)
            raise
        finally:
            if frame is not None:
                frame.unpersist()
            if spark is not None:
                spark.stop()


def main() -> None:
    """Parse explicit one-day inputs and print the processing result for the user."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-file", type=Path, required=True)
    parser.add_argument("--observation-date", type=date.fromisoformat, required=True)
    parser.add_argument("--rebuild", action="store_true", help="Rebuild the same source after code/contract/output changes")
    parser.add_argument("--replace", action="store_true", help="Approve replacement by a reviewed source file for this day")
    args = parser.parse_args()
    if not args.input_file.is_file() or args.input_file.suffix.lower() != ".parquet":
        parser.error("--input-file must be an existing Parquet file")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    result = run_ingestion(args.input_file, args.observation_date.isoformat(), args.rebuild, args.replace)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
