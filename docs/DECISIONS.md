# Technical Decisions

## 2026-12-18 — Local one-day Silver publication

- Use a JSON manifest with a local OS file lock rather than adding a database.
  It records source/contract/implementation hashes and processing attempts.
- Write immutable per-run Silver and quarantine directories. Publish both by
  atomically replacing the manifest's active-day pointer after verification.
  Readers must use that pointer; directory globbing across runs is unsafe.
- This avoids partially replacing a visible day when a job fails between writes.
  The trade-off is retaining old/unreferenced outputs and supporting only one
  local writer. Distributed storage/transactional tables are outside this scope.
- Replace a day's complete snapshot only on explicit `--replace`; never append
  another delivery to the current day or silently choose a conflicting record.
  Older deliveries cannot replace newer active ones. Code/contract rebuilds
  require `--rebuild`. No multi-file-per-day merging is implemented.
- Share rule expressions between profiling and Silver so their interpretations
  stay aligned. Schema changes/new venue categories require review before
  publication. Preserve NULL measurements and original source types/counts.

## 2026-12-18 — Daily Gold aggregation

- Read only the active, fingerprint-verified Silver snapshot for a UTC day.
  Gold does not re-ingest Raw or concatenate every Silver run directory.
- Group by observation date, country, state, city, and venue category. Preserve
  NULL grouping values and distinguish identically named cities across regions.
- Publish attention, capped dwell milliseconds, and gaze share with their own
  weighted numerators/denominators, plus source counts and measurement coverage.
  Retained numerators support correct later rollups; no weekly table is built.
- Verify each group with a separately expressed Spark SQL reference, tolerate
  floating-point rounding only, and verify stored results before publication.
- Reuse immutable run paths and atomic JSON publication in a separate Gold
  manifest. Take the Silver lock before the Gold lock to keep upstream stable
  during a build. This remains a local single-writer design, not distributed ACID.
- Later Silver replacement requires a Gold rerun. The recorded Silver run ID
  exposes lineage/staleness; automatic refresh orchestration is not implemented.
