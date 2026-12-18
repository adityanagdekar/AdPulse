# AdPulse

Audience intelligence and data engineering for Digital Out-of-Home advertising.

See [the Silver and Gold column guide](docs/SILVER_GOLD_COLUMNS.md) for every
stored field, examples, and the distinction between displaying one average
and recombining several weighted averages.

## Spark runtime check

With Python 3.11, the project's dependencies, and Java configured, activate
`.venv` and run from the project root:

```bash
source .venv/bin/activate
python src/adpulse/jobs/check_runtime.py
```

The script reads the first Trillboards source file by filename and prints the
total camera observation windows by venue category using Spark SQL. It runs
locally with two worker threads, stops Spark on exit, and does not write
analytical outputs or modify source files.

To choose a specific source file:

```bash
python src/adpulse/jobs/check_runtime.py \
  --input-file data/raw/public_attention_city_venue_hourly/public_attention_city_venue_hourly-2026-06-01.parquet
```

Use `python src/adpulse/jobs/check_runtime.py --help` for command-line help.
This is a runtime check. The one-day Silver and daily Gold builders are
described below. Airflow orchestration is not yet implemented.

## Audience profiling

With `.venv` active and Java configured, run from the project root:

```bash
python src/adpulse/ingestion/profile_audience.py
```

This profiles the first source file by filename. To choose another day:

```bash
python src/adpulse/ingestion/profile_audience.py \
  --input-file data/raw/public_attention_city_venue_hourly/public_attention_city_venue_hourly-2026-06-01.parquet
```

The JSON report is written under `data/reports/` and replaced on a rerun of the
same file. `--report-file /path/to/report.json` selects a different destination;
reports cannot be written into `data/raw/` or over the input file.

The report includes source SHA-256, contract SHA-256, Spark schema, row counts,
observation/delivery dates, extraction timestamps, missing values, numeric
ranges, metric support, key checks, exact duplicates and conflicting keys.
NaN and infinity are reported as nonfinite values; missing measurements are
not replaced with zero. An incompatible schema skips semantic checks but still
produces a schema report. A successful exit means profiling completed, not that
the input passed its contract. Review `rule_violation_counts` and
`rows_with_rule_violations`; these counts can overlap with duplicate findings.
Venue values and unexpected columns are exposed for review.

Profiling reads one file only and does not validate cross-file deliveries,
select an approved delivery, populate an ingestion manifest, quarantine rows,
or produce Silver/Gold outputs. Spark runs in UTC. A missing local hour cannot
be inferred from UTC without a separately established timezone mapping.

Report safety tests (no Spark startup):

```bash
python -B -m unittest discover -s tests -p 'test_profile_audience_io.py' -v
```

Explicit Spark integration tests use small synthetic fixtures only, without
reading or changing production datasets:

```bash
python -B -m unittest discover -s tests -p 'test_profile_audience_spark.py' -v
```

## One-day ingestion and Silver

With `.venv` active and Java configured, run from the project root:

```bash
python src/adpulse/jobs/build_silver.py \
  --input-file data/raw/public_attention_city_venue_hourly/public_attention_city_venue_hourly-2026-06-01.parquet \
  --observation-date 2026-06-01
```

The input must contain one complete observation day and one non-null source
delivery version. Null times/delivery dates are retained for row-level quarantine
when the other records establish the day and delivery. Mixed-day/delivery files,
incompatible or extra columns, and previously unseen venue categories require
review and fail the file before publication. An empty source is rejected.

The builder shares schema/range/key checks with profiling. Invalid records and
all original copies of conflicting keys go to quarantine, with an array of
`_validation_errors`. Exact copies of valid, nonconflicting records contribute
once to Silver. Missing locations remain NULL and are flagged in
`_unknown_location_fields`; missing measurements and all original counts remain
unchanged. Both outputs carry source filename/path/checksum, source delivery,
contract hash, ingestion timestamp, and pipeline run ID. Repository revision is
NULL because it was not recorded during the original download.

Outputs are isolated by attempt:

```text
data/silver/audience/observation_date=2026-06-01/run_id=<id>/
data/quarantine/audience/observation_date=2026-06-01/run_id=<id>/
data/state/ingestion_manifest.json
```

The manifest stores running/failed/succeeded attempts. Its `active_days` maps each
observation date to its successful run ID; that run contains the approved Silver
and quarantine paths. **Readers must resolve this pointer instead of globbing
all run directories**, which would include older versions and failed attempts.
Publication is one atomic manifest update after output counts and original-value
round trips pass. Raw source files are never modified.

Source accounting must satisfy:

```text
source_rows = accepted_rows + quarantined_rows + duplicate_extra_rows
```

The profiled June 1 source is expected to yield 43 accepted records, zero
quarantined records, and zero duplicate copies. This is an expectation from the
profile, not a result from an executed Silver job.

Run the identical command again: unchanged source, contract, implementation, and
output hashes produce `status: skipped` without starting Spark. Use `--rebuild`
to intentionally rebuild the same source after code/contract changes or damaged
outputs. A different source file/checksum for an already active day requires
review and `--replace`; older delivery dates are refused even with this flag.
Replacement assumes the chosen source file is a complete snapshot of that day,
not a fragment to append. Multiple source fragments per day are not supported.

The job uses a local file lock for one writer. Failed attempts can leave orphan
output directories, but never change the active pointer; rerunning creates a
new attempt. No automatic deletion is performed. After a process crash an attempt
may remain marked running; a retry is safe because only succeeded runs are active.

Non-Spark tracking/retry tests:

```bash
python -B -m unittest discover -s tests -p 'test_ingestion_state.py' -v
```

The Spark integration command above also checks Silver splitting, NULL
preservation, row accounting, and Parquet/provenance round trips using isolated
synthetic fixtures. It must be run explicitly; importing the modules or viewing
CLI help does not launch Spark.

## Daily city–venue Gold summary

With `.venv` activated and Java configured, first run the new Spark tests:

```bash
python -B -m unittest discover -s tests -p 'test_gold_spark.py' -v
```

Then build the first historical day:

```bash
python src/adpulse/jobs/build_gold.py --observation-date 2026-06-01
```

The job resolves the approved Silver run from the ingestion manifest, checks its
output hashes, and requires its contract hash to match the current contract.
It never reads Raw directly and never includes quarantine or obsolete Silver runs.
It groups by UTC observation date, country, state, city, and venue category.
Country/state remain part of the key to distinguish cities with matching names.
NULL geography is retained as an unknown group.

| Gold field | Meaning |
|---|---|
| `source_row_count` | Number of accepted hourly Silver records contributing to this group |
| `observed_hour_count` | Distinct UTC hours represented; not necessarily 24 |
| `screen_hours` | Sum of source screen counts across observed hourly rows; not unique screens or measured uptime |
| `camera_windows` and the three other source `*_windows` fields | Sum of the corresponding source observation counts |
| `attention_mean` | Weighted head-pose attention, using camera windows |
| `dwell_ms_mean` | Weighted capped dwell, in milliseconds, using dwell windows |
| `gaze_share_mean` | Weighted measured on-screen gaze share, 0–1, using gaze windows |
| `attention_windows`, `dwell_windows`, `gaze_windows` | Eligible denominators for each published mean; rows missing that mean are excluded |
| `<metric>_weighted_sum` | Numerator retained so later rollups can recombine sums and weights correctly |
| `dwell_window_coverage`, `gaze_window_coverage` | Eligible metric windows divided by all camera windows; observation coverage, not a percentage of people |
| `_silver_run_id`, `_gold_run_id`, `_contract_sha256`, `_delivery_date`, `_built_at_utc` | Lineage and processing provenance |

Zero supporting windows yield a NULL mean and zero window coverage when camera
windows are present. A zero measured attention value remains zero. NULL does not
become zero gaze. No dwell value is converted to seconds in this table.

Verification compares every group with an independent SQL expression over the
same Silver data: group presence/uniqueness, source counts, screen-hours, window
sums, weighted numerators, denominators, means, and coverage. Counts match
exactly; floating results use absolute tolerance `1e-10` plus relative tolerance
`1e-8`. These checks run before publication and on the stored Parquet output.
A further bidirectional `exceptAll` checks Parquet round-trip values/provenance.
The verifier is a consistency check, not independent proof of sensor accuracy.

Outputs and tracking:

```text
data/gold/daily_city_venue/observation_date=2026-06-01/run_id=<id>/
data/state/gold_manifest.json
```

Resolve active Gold output paths through `gold_manifest.json`, not by globbing
all runs. The job previews up to 20 groups with their averages and support counts,
then prints `gold_path` and verification counts in the successful run receipt. The exact
number of Gold rows depends on the number of city–venue groups in Silver.
Rerunning unchanged input/logic with intact Gold bytes skips without starting
Spark; `--rebuild` forces a fresh attempt. Changed active Silver, contract, logic,
or damaged Gold automatically requires a new Gold attempt on the next invocation.
If the contract changed since Silver was validated, rebuild Silver first.

Gold holds the local Silver lock and Gold lock in that order while processing.
It records failures without moving the old Gold pointer. Old/orphan runs are
retained. A subsequently replaced Silver day makes existing Gold stale until the
Gold job is rerun; its `_silver_run_id` identifies the snapshot it summarizes.
The job does not orchestrate refreshes or create an Airflow DAG.

What this enables: compare measured attention and dwell across city–venue groups
for a day, and identify comparisons supported by little measurement evidence.
Differences in audience coverage are not proof of ad effectiveness. For June 1,
the profiled/accepted source has no gaze readings, so Gold gaze averages should
remain NULL. Actual Gold results await running the job.

Non-Spark Gold tracking tests:

```bash
python -B -m unittest discover -s tests -p 'test_gold_state.py' -v
```

The real Spark tests use hand-calculated unequal-weight examples (preventing
accidental unweighted means), unknown geography, missing measurements, deliberate
corruption, and Parquet round trips. Synthetic fixtures remain separate from
source/analytical datasets. No dependencies were added for this stage.
