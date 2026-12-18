# AdPulse

Audience intelligence and data engineering for Digital Out-of-Home (DOOH) advertising.

AdPulse turns hourly audience observations into validated data and daily
city–venue summaries for comparing attention, dwell, and measurement coverage.

## What works today

- **Profiling:** schema checks, missing values, and duplicate detection.
- **Silver:** validated ingestion, quarantine, deduplication, and source lineage.
- **Gold:** daily weighted audience metrics with reconciliation checks.
- **Run tracking:** manifest-based publication and skips for unchanged reruns.

Current scope is local, one-day processing. Airflow orchestration is planned.

```text
Raw Parquet → Validated Silver → Daily Gold summaries
                   ↓
               Quarantine
```

## Documentation

- [Dataset contract](docs/DATASET.md) — source schema and limitations.
