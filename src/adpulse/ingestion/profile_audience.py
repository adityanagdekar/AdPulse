"""Profile one Trillboards Parquet file without changing its records."""

import argparse
import hashlib
import json
import logging
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[3]
RAW_DIRECTORY = PROJECT_ROOT / "data" / "raw"
SOURCE_DIRECTORY = RAW_DIRECTORY / "public_attention_city_venue_hourly"
REPORT_DIRECTORY = PROJECT_ROOT / "data" / "reports"
import sys

if __package__ in (None, ""):
    sys.path.insert(0, str(PROJECT_ROOT / "src"))

from adpulse.ingestion.validation import (
    KEY, COUNTS, MEANS, EXPECTED_COLUMNS, WEIGHTS, schema_findings, validation_rules,
)


def sha256_file(path: Path) -> str:
    """Return a content fingerprint so we can identify a specific file version."""
    digest = hashlib.sha256()
    with path.open("rb") as source:
        # Read 1 MB at a time instead of loading the entire file into Python memory.
        # Each chunk contributes to the same fingerprint; the file stays unchanged.
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def validate_paths(input_file: Path, report_file: Path) -> None:
    """Check the input exists and prevent a report from overwriting raw data."""
    if not input_file.is_file() or input_file.suffix.lower() != ".parquet":
        raise ValueError(f"Expected an existing Parquet file: {input_file}")
    # Resolve paths before comparing them so symlinks and '..' cannot bypass checks.
    if report_file.resolve() == input_file.resolve():
        raise ValueError("The report must not overwrite its source file")
    if report_file.resolve().is_relative_to(RAW_DIRECTORY.resolve()):
        raise ValueError("Reports must be written outside data/raw")
    if report_file.suffix.lower() != ".json":
        raise ValueError("The report filename must end in .json")


def write_report(report: dict, destination: Path) -> None:
    """Publish a complete JSON report, replacing an older report of this file."""
    # Serialize first. If the report contains invalid JSON numbers such as NaN,
    # fail before touching an existing report.
    payload = json.dumps(report, indent=2, allow_nan=False) + "\n"
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        # Write beside the destination so os.replace can publish the completed
        # file atomically: readers see either the previous report or the new one.
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=destination.parent, delete=False,
        ) as output:
            temporary = Path(output.name)
            output.write(payload)
        os.replace(temporary, destination)
    finally:
        # Clean up a leftover temporary file if writing or replacement failed.
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def profile_dataframe(df) -> dict:
    """Return descriptive statistics and contract findings for one Spark DataFrame.

    Spark evaluates the checks over source rows. The returned Python dictionary
    contains summary results; the original DataFrame is not changed.
    """
    from functools import reduce
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    # Compare the actual column names and Spark types with our dataset contract.
    missing, unexpected, type_issues = schema_findings(df)
    fields = {field.name: field.dataType for field in df.schema}
    report = {
        "row_count": df.count(),
        "schema": {name: dtype.simpleString() for name, dtype in fields.items()},
        "missing_columns": missing,
        "unexpected_columns": unexpected,
        "incompatible_types": type_issues,
    }
    if missing or type_issues:
        # Keep the schema findings, but skip expressions that would fail or give
        # misleading results when a required column is absent or has a wrong type.
        report["contract_checks_status"] = "skipped_due_to_incompatible_schema"
        return report

    # Each rule is a Spark boolean expression: True means that row has this issue.
    # These expressions count findings; they do not remove or repair records.
    rules, finite = validation_rules()
    def count_when(condition):
        """Count matching rows, returning zero even for an empty DataFrame."""
        # when/otherwise converts True to 1 and False or NULL to 0, then sums them.
        return F.coalesce(F.sum(F.when(condition, 1).otherwise(0)), F.lit(0))

    # Collect many checks in one aggregation instead of running a separate Spark
    # action for every rule. Aliases identify each result when assembling JSON.
    expressions = [count_when(condition).alias("rule__" + name)
                   for name, condition in rules.items()]
    # A row may break several rules. OR combines them to count that row only once
    # in rows_with_rule_violations; individual rule counts can still overlap.
    any_issue = reduce(lambda left, right: left | right,
                       [F.coalesce(condition, F.lit(False)) for condition in rules.values()])
    expressions.append(count_when(any_issue).alias("rows_with_rule_violations"))
    expressions += [count_when(F.col(name).isNull()).alias("null__" + name) for name in df.columns]
    for name in COUNTS + MEANS:
        value = F.col(name) if name in COUNTS else F.when(finite[name], F.col(name).cast("double"))
        expressions += [F.min(value).cast("string").alias("min__" + name),
                        F.max(value).cast("string").alias("max__" + name)]
    for mean, weight in WEIGHTS.items():
        # Record the denominator appropriate to this metric. In particular,
        # head-pose attention uses camera_windows, not head_pose_index_windows.
        expressions += [count_when(finite[mean]).alias("measured_rows__" + mean),
                        F.coalesce(F.sum(F.when(finite[mean], F.col(weight))), F.lit(0))
                        .cast("string").alias("weight__" + mean)]
    stats = df.agg(*expressions).first().asDict()

    # Use a separate DataFrame to measure exact duplicate copies. After removing
    # those copies for this analysis only, repeated keys within the same delivery
    # represent conflicting records. The original df keeps every source row.
    unique_records = df.dropDuplicates()
    conflicts = unique_records.groupBy("delivery_date", *KEY).count().filter(F.col("count") > 1)
    conflict_stats = conflicts.agg(
        F.count("*").alias("groups"),
        F.coalesce(F.sum("count"), F.lit(0)).alias("distinct_records"),
    ).first()

    # Assemble aggregate findings and small grouped summaries for the JSON report.
    # Numeric ranges/weight sums use strings to preserve large decimal precision.
    report.update({
        "contract_checks_status": "completed",
        "null_counts": {name: stats["null__" + name] for name in df.columns},
        "rule_violation_counts": {name: stats["rule__" + name] for name in rules},
        "rows_with_rule_violations": stats["rows_with_rule_violations"],
        "numeric_ranges": {name: {"min": stats["min__" + name], "max": stats["max__" + name]}
                           for name in COUNTS + MEANS},
        "metric_support": {mean: {"weight_column": weight,
                                  "rows_with_finite_mean": stats["measured_rows__" + mean],
                                  "weight_sum_for_finite_means": stats["weight__" + mean]}
                           for mean, weight in WEIGHTS.items()},
        "exact_duplicate_extra_rows": report["row_count"] - unique_records.count(),
        "conflicting_key_groups": conflict_stats["groups"],
        "distinct_records_in_conflicting_groups": conflict_stats["distinct_records"],
        "observation_dates": [row.asDict() for row in df.groupBy(
            F.to_date("hour_start").cast("string").alias("observation_date")
        ).count().orderBy("observation_date").collect()],
        "delivery_dates": [row.asDict() for row in df.groupBy(
            F.col("delivery_date").cast("string").alias("delivery_date")
        ).count().orderBy("delivery_date").collect()],
        "extraction_times": [row.asDict() for row in df.groupBy(
            F.col("extracted_at").cast("string").alias("extracted_at_utc")
        ).count().orderBy("extracted_at_utc").collect()],
        "venue_categories": [row.asDict() for row in df.groupBy("venue_category")
                             .count().orderBy("venue_category").collect()],
    })
    return report


def main() -> None:
    """Select an input, run local Spark profiling, and safely publish its report."""
    # Explicit paths are optional. Sorting makes the default source selection
    # repeatable rather than dependent on filesystem discovery order.
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-file", type=Path, help="Default: first source file by filename")
    parser.add_argument("--report-file", type=Path, help="Default: data/reports/<source>.profile.json")
    args = parser.parse_args()
    files = sorted(SOURCE_DIRECTORY.glob("*.parquet")) if args.input_file is None else []
    if args.input_file is None and not files:
        parser.error(f"No source files found in {SOURCE_DIRECTORY}")
    source = (args.input_file if args.input_file is not None else files[0]).resolve()
    destination = (args.report_file or REPORT_DIRECTORY / f"{source.stem}.profile.json").resolve()
    try:
        validate_paths(source, destination)
    except ValueError as error:
        parser.error(str(error))

    # Delay loading Spark until CLI validation finishes; --help needs no JVM.
    from pyspark.sql import SparkSession

    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    checksum = sha256_file(source)
    contract = PROJECT_ROOT / "docs" / "DATASET.md"
    # Run with two local worker threads. UTC makes timestamp grouping and key
    # reconstruction independent of the laptop's timezone.
    spark = (SparkSession.builder.master("local[2]").appName("adpulse-audience-profile")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    frame = None
    try:
        spark.sparkContext.setLogLevel("WARN")
        # Profiling makes several Spark queries over the same file. Caching lets
        # those queries reuse the loaded data instead of repeatedly reading it.
        frame = spark.read.parquet(str(source)).cache()
        report = profile_dataframe(frame)
        # Attach provenance so the report identifies its source bytes, contract
        # document, runtime version, and creation time. Unknown revision stays NULL.
        report.update({
            "profile_definition_version": 1,
            "created_at_utc": datetime.now(timezone.utc).isoformat(),
            "source": {"filename": source.name, "path": str(source),
                       "source_relative_path": source.relative_to(RAW_DIRECTORY.resolve()).as_posix()
                       if source.is_relative_to(RAW_DIRECTORY.resolve()) else None,
                       "sha256": checksum,
                       "bytes": source.stat().st_size, "repository_revision": None},
            "contract_sha256": sha256_file(contract) if contract.is_file() else None,
            "spark_version": spark.version,
            "session_timezone": "UTC",
            "notes": ["Profiling only: no records are rejected, deduplicated or modified.",
                      "Rule counts overlap; rows_with_rule_violations counts each row once.",
                      "Duplicate analysis covers this file only, within each delivery.",
                      "Numeric ranges and large weight sums are JSON strings to preserve precision.",
                      "New venue categories require review against the source documentation."],
        })
        # Refuse to publish a report if another process changed the source while
        # we were reading it; that report could describe an inconsistent snapshot.
        if sha256_file(source) != checksum:
            raise RuntimeError("Source changed during profiling; report was not published")
        write_report(report, destination)
        logging.info("Profiled %s rows. Report: %s", report["row_count"], destination)
        logging.info("Schema check: %s; rows with rule violations: %s",
                     report["contract_checks_status"], report.get("rows_with_rule_violations", "not evaluated"))
    finally:
        # Release cached data and stop the JVM connection even if profiling fails.
        if frame is not None:
            frame.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
