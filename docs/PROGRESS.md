# Implementation Progress

## 2026-12-15 — Project structure

- Added `dags/` for Airflow workflows.
- Added the `src/adpulse/` Python package with `ingestion/` and `jobs/` subpackages.
- Added `tests/` for future pipeline tests.
- Preserved the existing `data/raw/` directory as the Bronze source layer.
- Added `data/silver/` and `data/gold/` for validated and analytical outputs.
- Added placeholder files to retain empty directories in version control.
- Added ignore rules for datasets, generated outputs, local credentials, and runtime files.

This task creates the directory scaffold only. No ingestion logic, Spark jobs,
Airflow workflows, or dependency installations have been implemented.

## 2026-12-16 — Reusable Spark runtime check

- Added `src/adpulse/jobs/check_runtime.py` to maintain the one-file Spark SQL
  check as project code rather than an inline terminal snippet.
- The check selects a deterministic default source file, supports an explicit
  `--input-file`, and prints camera-window totals by venue category.
- Added usage instructions in `README.md`.
- Source files remain untouched; no Silver or Gold outputs are produced.
- Full Spark execution is pending the user's manual run. Syntax, command-line
  help, and rejection of a missing input file were checked without launching Spark.

## Dataset contract

- Documented source schema, observation key, delivery provenance,
  metric definitions, and averaging weights in docs/DATASET.md.
- Defined duplicate, revision, invalid-record, and schema-change policies.
- Full-dataset validation and automated enforcement remain pending.

## 2026-12-17 — One-file audience profiler

- Added `src/adpulse/ingestion/profile_audience.py` for manual, read-only source
  profiling with Spark. It writes a JSON report under ignored `data/reports/`.
- Included schema, source/contract checksums, date/version metadata, nulls,
  ranges, averaging support, contract rule counts, and within-file duplicates.
- Exact duplicates and conflicting keys are measured without changing records.
- Full Spark execution remains under the user's control; this change does not
  implement ingestion tracking, quarantine, delivery selection, or Silver.
- Verified syntax, command-line help, missing-input handling, and four report
  safety tests using `.venv`. Added separate Spark integration tests with
  synthetic fixtures for the user to run; these have not been executed yet.

## 2026-12-18 — First source profile reviewed

- Reviewed the user's generated profile for observation date `2026-06-01`,
  delivered in the `2026-11-11` source vintage: 43 records across three venues.
- No missing/extra columns, incompatible types, implemented row-rule violations,
  exact duplicate copies, or conflicting observation keys were reported.
- Six dwell means are missing consistently with zero supporting dwell windows.
  All 43 gaze means are missing, with zero gaze windows; these remain unknown.
- Face-count and attention measurements each have 5,583 supporting windows;
  dwell has 3,329 supporting windows across 37 measured rows.
- Confirmed the current source and dataset-contract SHA-256 checksums match
  those recorded in the report. No Spark job was rerun during this review.
- These findings cover one source file only. Full-history profiling, Spark
  integration tests, ingestion tracking, and Silver publication remain pending.

## 2026-12-18 — One-day ingestion and Silver implementation

- Added commented `ingestion/manifest.py`, `ingestion/validation.py`, and
  `jobs/build_silver.py`; the profiler now reuses shared validation expressions.
- Implemented source/contract/code fingerprints, local single-writer locking,
  attempt status tracking, and manifest-based publication of immutable outputs.
- Silver preserves original values and adds provenance/unknown-location flags.
  Quarantine keeps original invalid/conflicting records plus rejection reasons;
  valid exact duplicate copies are separately reconciled in the run counts.
- Implemented successful-rerun skips with output fingerprints, explicit rebuild
  and replacement flags, count checks, and Parquet round-trip value checks.
- Verified four report IO tests and six tracking/retry/failure tests without
  launching Spark; CLI help and Python syntax were checked. Added Spark tests
  for Silver rules and output/provenance round trips for the user to execute.
- No source ingestion or Silver job has been executed by the agent. First-day
  output counts and full Spark integration checks remain pending the user's run.
- Documented run commands and publication/replacement limitations in README.md
  and DECISIONS.md. No dependencies or Airflow infrastructure were added.

## 2026-12-18 — First Silver run confirmed

- The developer reported successful Python and Spark test execution and shared
  the first successful Silver run. The local manifest confirms `2026-06-01`
  is active with 43 source/accepted rows, zero quarantine rows, and zero removed
  duplicate copies, from the November 11 delivery.
- No full-history ingestion, Gold tables, or Airflow project DAG is completed.
  The real-source unchanged-rerun check has not yet been confirmed.

## 2026-12-18 — Daily Gold implementation

- Added commented `jobs/build_gold.py` for one UTC day's city–venue audience
  summary, consuming only the manifest-approved Silver snapshot.
- Implemented weighted attention/dwell/gaze, preserved numerator/denominator
  counts, source-hour/screen-hour totals, measurement coverage, and lineage.
- Added per-group SQL reconciliation before/after Parquet writing and value
  round-trip checks. Gold runs publish through a separate atomic manifest;
  source fingerprint checks, local locking, rerun skips, and failure tracking
  follow the existing local ingestion design.
- Four non-Spark Gold state tests passed; syntax and CLI help were checked.
  Five real Spark tests and the first-day Gold job remain for the user to run.
- No Spark jobs or source-data processing were executed by the agent. Actual
  Gold group counts, weighted results, and insights remain pending execution.

## 2026-12-18 — Silver/Gold column reference

- Added `docs/SILVER_GOLD_COLUMNS.md` covering every physical column with
  definitions and illustrative examples, including provenance and weighted
  rollup calculations. Linked the guide from README.md.
- Compared the guide with current active Parquet schemas: 26 Silver fields and
  28 Gold fields are covered. Metadata shows 43 Silver rows and 5 Gold groups
  for June 1; the user has now produced the Gold output.
- Explained why a stored city–venue mean is converted directly to seconds while
  a venue-wide rollup recombines numerators and denominators before conversion.
- This documentation task read metadata/manifests only and did not rerun Spark.
