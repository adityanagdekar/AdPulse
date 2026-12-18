# Silver and Gold column guide

This guide matches the physical columns in the active June 1, 2026 Parquet
outputs and their current writers. Silver contains 26 columns and 43 rows;
Gold contains 28 columns and 5 daily city–venue groups. Those row counts were
read from current Parquet metadata; they do not describe the full history.

All numerical examples below are illustrative, not results from the real files.
The current first-day source has no gaze measurements; its Gold gaze averages
remain NULL. UTC timestamps are written by Spark in a UTC session, although the
physical Parquet timestamp shown by some viewers may omit a timezone label.

## Why the two SQL dwell expressions differ

Both queries report the same measurement: average capped dwell in seconds.
They operate at different grouping levels.

Query 2 displays an already calculated daily city–venue average:

```sql
dwell_ms_mean / 1000.0 AS capped_dwell_seconds
```

For a single Gold row:

`dwell_ms_mean = dwell_weighted_sum / dwell_windows`

Query 3 combines several Gold city groups into a daily venue-category average:

```sql
SUM(dwell_weighted_sum)
  / NULLIF(SUM(dwell_windows), 0)
  / 1000.0 AS capped_dwell_seconds
```

Hypothetical example: City A has 1,000 ms average dwell over 2 windows; City B
has 3,000 ms over 18 windows. Query 2 displays 1 second and 3 seconds separately.
Query 3 reports `(1000*2 + 3000*18) / (2+18) / 1000 = 2.8 seconds`.
Simply averaging their displayed means gives 2 seconds, overrepresenting City A.
If you applied the second expression to only one Gold group, it would produce
the same result as the first expression, apart from rounding.

`NULLIF(..., 0)` avoids division by zero and preserves an unmeasured average
as NULL. `ROUND` only controls displayed precision. The alias
`capped_dwell_seconds` is an SQL result name, not a stored Gold column.

## A consistent example for reading the columns

Imagine two accepted hourly rows in the same city and retail category:

| Value | Hour A | Hour B |
|---|---:|---:|
| screens | 1 | 2 |
| camera_windows | 10 | 90 |
| head_pose_index_mean | 0.9 | 0.3 |
| head_pose_index_windows | 5 | 60 |
| dwell_capped_ms_mean | 1000 | 3000 |
| dwell_capped_windows | 2 | 18 |
| gaze_pct_mean | 0.5 | 0.25 |
| gaze_pct_windows | 2 | 8 |

Their Gold row has 100 camera windows, attention 0.36, dwell 2,800 ms, gaze
share 0.3, dwell coverage 0.2, and gaze coverage 0.1. The tables below reuse
these illustrative values. They are not real first-day performance metrics.

## Silver: original source fields

Grain: one UTC hour + country + state + city + venue category, from the approved
delivery. Measurements and source observation counts retain their original values.

| Column | Meaning | Example / interpretation |
|---|---|---|
| `hour_start` | Start of the observation hour in UTC | `2026-06-01 14:00:00` represents the 14:00 UTC hour |
| `country` | Registered country | `US`; does not identify each observed person's nationality |
| `state` | Registered state/region | `VA`; NULL remains unknown |
| `city` | Registered city/market | `Example City`; vehicle screens use their registered market |
| `venue_category` | Registered venue type | `retail` or `transit` |
| `screens` | Distinct screens contributing windows to this hourly row | `2` means two participating screens, not two viewers |
| `camera_windows` | Camera observation intervals, approximately 10 seconds each | `90` observations; not 90 unique people |
| `face_count_mean` | Mean detected faces per camera window | `1.5` means an average, not 1.5 unique visitors |
| `dwell_capped_ms_mean` | Mean dwell per eligible window in milliseconds; each window's contribution capped at its own length | `3000` means 3 seconds of capped dwell per eligible window |
| `dwell_capped_windows` | Windows with a start time, supporting the dwell mean | `18` windows support that average; not only windows whose dwell was reduced by the cap |
| `head_pose_index_mean` | Mean device head-pose/eye-open attention index, 0–1, over all camera windows | `0.3` is an indicator; not 30% of people watching |
| `head_pose_index_windows` | Windows with a positive head-pose index | `60` positive readings; attention still averages over all 90 camera windows |
| `gaze_pct_mean` | Mean measured on-screen gaze share, stored as 0–1 | `0.25` is 25% measured gaze share, not 25% of unique people |
| `gaze_pct_windows` | Windows carrying a gaze reading | `8` supporting windows; zero means no gaze reading |
| `delivery_date` | Publisher's delivery/vintage date | November 11 delivery can contain June 1 observations |
| `extracted_at` | Publisher's UTC extraction/staging time | Distinct from observation time and our ingestion time |
| `row_key` | Publisher's serialized observation key, with components separated by pipes | `2026-06-01 14:00:00|US|VA|Example City|retail`; missing components are empty |

## Silver: processing/provenance fields

An underscore identifies metadata added by our pipeline. It does not mean the
field is private, a primary key, or a special Parquet feature.

| Column | Meaning | Example / interpretation |
|---|---|---|
| `_source_filename` | Original source file's basename | `public_attention_city_venue_hourly-2026-06-01.parquet` |
| `_source_path` | Absolute source path on the processing machine | `/.../data/raw/.../source.parquet`; a path, not copied source content |
| `_source_sha256` | SHA-256 fingerprint of the original file bytes | `fd69…` is an abbreviated display; stored value has 64 hexadecimal characters |
| `_source_delivery_date` | Selected source delivery date attached to the run's rows | `2026-11-11`; normally matches original `delivery_date` in accepted rows |
| `_source_repository_revision` | Publisher repository revision, if recorded | Currently NULL because the original download did not record it |
| `_contract_sha256` | Fingerprint of the contract document used for validation | Identifies the rules document, not an audience measurement |
| `_pipeline_run_id` | ID of the Silver processing attempt | A generated UUID-like string shared by the run's rows |
| `_ingested_at_utc` | Time this pipeline created the records | Can be months after `hour_start` |
| `_unknown_location_fields` | Array naming missing location/category components | `["city"]` flags unknown city; `[]` means none are missing |

Quarantine has the same original fields and provenance plus
`_validation_errors`, an array of rejection reasons such as
`["negative_face_count_mean"]`. This extra field is not in accepted Silver.

## Gold: identity and volume fields

Grain: one UTC date + country + state + city + venue category. Hourly rows from
Silver are combined within that key. NULL geography remains a separate unknown
group. Identically named cities in different states/countries remain distinct.

| Column | Meaning | Example / interpretation |
|---|---|---|
| `observation_date` | UTC date being summarized | `2026-06-01`, derived from Silver `hour_start` |
| `country` | Registered country for this group | `US`; same meaning as Silver |
| `state` | Registered state/region for this group | `VA`; same meaning as Silver |
| `city` | Registered city/market for this group | `Example City`; same meaning as Silver |
| `venue_category` | Venue category for this group | `retail`; same meaning as Silver |
| `source_row_count` | Number of accepted hourly Silver rows contributing | `2` from the two illustrative hours |
| `observed_hour_count` | Number of distinct UTC hours represented | `2`; not automatically all 24 hours or proof of continuous camera coverage |
| `screen_hours` | Sum of hourly source screen counts | `1 + 2 = 3`; not three unique screens or three verified hours of uptime |
| `camera_windows` | Sum of all contributing camera-window counts | `10 + 90 = 100` |
| `dwell_capped_windows` | Sum of source dwell-support counts | `2 + 18 = 20` |
| `head_pose_index_windows` | Sum of source positive head-pose reading counts | `5 + 60 = 65`; not attention's denominator |
| `gaze_pct_windows` | Sum of source gaze-support counts | `2 + 8 = 10` |

## Gold: weighted metrics and coverage

An eligible contribution has a finite, nonmissing mean and a positive supporting
window count. Missing means contribute neither value nor weight. Numerical
weighted sums use floating-point arithmetic; window counts retain exact integral
representations. Keep numerators and denominators for further aggregation.

| Column | Meaning | Example / calculation |
|---|---|---|
| `attention_weighted_sum` | Sum of each eligible hourly attention mean times its camera windows | `0.9*10 + 0.3*90 = 36` index-window units; not a people count |
| `attention_windows` | Camera windows supporting finite attention means | `10 + 90 = 100` |
| `attention_mean` | `attention_weighted_sum / attention_windows` | `36/100 = 0.36`, still a 0–1 indicator |
| `dwell_weighted_sum` | Sum of eligible hourly capped dwell means times their dwell windows | `1000*2 + 3000*18 = 56000` ms-window units; not total visit time |
| `dwell_windows` | Windows supporting finite dwell means | `2 + 18 = 20` |
| `dwell_ms_mean` | `dwell_weighted_sum / dwell_windows`, in milliseconds | `56000/20 = 2800` ms; divide by 1000 to display 2.8 seconds |
| `gaze_weighted_sum` | Sum of eligible gaze means times their gaze windows | `0.5*2 + 0.25*8 = 3` share-window units |
| `gaze_windows` | Windows supporting finite gaze means | `2 + 8 = 10` |
| `gaze_share_mean` | `gaze_weighted_sum / gaze_windows` | `3/10 = 0.3`, or 30% measured gaze share |
| `dwell_window_coverage` | `dwell_windows / camera_windows` | `20/100 = 0.2`; dwell measured in 20% of camera windows |
| `gaze_window_coverage` | `gaze_windows / camera_windows` | `10/100 = 0.1`; gaze measured in 10% of camera windows |

When no gaze is measured: `gaze_weighted_sum = 0`, `gaze_windows = 0`,
`gaze_share_mean = NULL`. Coverage is zero when camera windows exist.
This preserves the difference between an unmeasured mean and a measured zero.

`dwell_capped_windows`/`gaze_pct_windows` retain summed source counts, whereas
`dwell_windows`/`gaze_windows` are the actual denominators eligible for Gold's
means. They normally agree for accepted Silver under the current contract.
Keeping them separate makes their meanings explicit. Similarly,
`attention_windows` normally matches `camera_windows`, not positive-pose counts.

Coverage is the fraction of observations supporting a metric, not a confidence
interval, percentage of visitors, detection accuracy, or campaign success rate.

## Gold: provenance fields

| Column | Meaning | Example / interpretation |
|---|---|---|
| `_silver_run_id` | Approved Silver run summarized by this Gold run | Allows tracing Gold back to exact hourly inputs |
| `_gold_run_id` | ID of the Gold processing attempt | Changes for a newly built Gold version |
| `_contract_sha256` | Contract-document fingerprint associated with the build | Must match the source Silver contract when Gold is built |
| `_delivery_date` | Delivery date of the summarized source vintage | `2026-11-11`; not necessarily the observation date |
| `_built_at_utc` | When the Gold table was built | A processing timestamp, not when audiences were observed |

Run status, output inventories, and the Gold implementation hash are recorded in
the manifest/run receipt, not as additional columns inside these Parquet files.
Paths such as `run_id=...` are directory partitions, distinct from explicitly
stored `_gold_run_id`. Some readers can additionally infer partition columns;
the tables above describe fields physically written into the current files.

## Reading further summaries correctly

- One Gold city–venue row: display its stored mean, converting units if desired.
- Several groups: sum numerators, sum denominators, then divide.
- Coverage across groups: sum eligible windows divided by sum camera windows;
  do not simply average per-group coverage percentages.
- Do not sum `observed_hour_count` across venues to claim unique city hours;
  the same UTC hour can be represented in multiple venue groups.
- Read the active manifest-selected run; globbing across historical run versions
  can double count the same observations.
