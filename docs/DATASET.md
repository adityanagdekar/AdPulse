# Trillboards Audience Dataset Contract

Contract version: 1
Status: Defined; full-dataset validation pending

## Source and scope

Source:
https://huggingface.co/datasets/trillboards/screen-attention-by-city-venue-hour

Local source directory:
data/raw/public_attention_city_venue_hourly/

The dataset contains historical, aggregated audience measurements.
Original Parquet files must remain unchanged.

It does not contain individual visitor identities, ad playback logs,
campaign budgets, or screen-failure events.

## Record identity

One observation represents:

UTC hour + country + state + city + venue_category

This composite key must be unique within the selected source delivery.

`row_key` is the publisher's serialized representation of that key.
Preserve it. Missing key components are represented by empty components
in the publisher's serialized key.

Missing geographic information must remain missing; do not invent locations.

## Schema and metric definitions

| Column | Expected type | Meaning |
|---|---|---|
| hour_start | UTC timestamp | Observation hour; a camera window belongs to the hour it closed |
| country | Nullable string | Registered country |
| state | Nullable string | Registered state/region |
| city | Nullable string | Registered city |
| venue_category | Nullable string | Registered venue category |
| screens | Integer | Distinct screens contributing camera windows |
| camera_windows | Integer | Camera observation windows, approximately 10 seconds each |
| face_count_mean | Nullable number | Average detected faces per camera window |
| dwell_capped_ms_mean | Nullable number | Average capped dwell per eligible window, in milliseconds |
| dwell_capped_windows | Integer | Windows carrying a start time, used for dwell averaging |
| head_pose_index_mean | Number | Average head-pose attention index, between 0 and 1 |
| head_pose_index_windows | Integer | Windows whose head-pose index is above zero |
| gaze_pct_mean | Nullable number | Average measured on-screen gaze share, between 0 and 1 |
| gaze_pct_windows | Integer | Windows carrying a gaze reading |
| delivery_date | Date | Source delivery/vintage date |
| extracted_at | UTC timestamp | Source extraction/staging time |
| row_key | String | Publisher's serialized observation key |

Location describes the screen's registered location. For vehicle screens,
it represents the registered market rather than an exact movement location.

Dwell is capped at each window's own duration. Do not impose a universal
10,000 ms maximum: approximately 10 seconds is not a guaranteed window length.

## Correct aggregation

Use weighted averages:

aggregate_mean = SUM(row_mean * row_weight) / SUM(row_weight)

| Metric | Weight |
|---|---|
| face_count_mean | camera_windows |
| head_pose_index_mean | camera_windows |
| dwell_capped_ms_mean | dwell_capped_windows |
| gaze_pct_mean | gaze_pct_windows |

For a missing mean, exclude that row from both that metric's numerator
and denominator. A zero total denominator produces NULL.

Never replace missing measurements with zero.

`head_pose_index_windows` is NOT the denominator for head-pose attention.

Preserve weighted sums and supporting counts in analytical outputs so
daily results can be correctly combined into weekly results.

## Source delivery versions

Observation dates and delivery dates are different concepts.

Track each source file using:
- Source-relative filename
- SHA-256 checksum
- delivery_date
- Source repository revision, if known

Do not fabricate a repository revision when it was not recorded.

`extracted_at` is provenance; it is not the observation time and must not
automatically determine which conflicting record wins.

Preserve all original deliveries. Silver represents one approved delivery
version for each observation date.

A newer approved delivery replaces the affected day's analytical records;
it is not appended to the previous version of that same day.

## Duplicate handling

- An already processed file with the same identity and checksum is skipped.
- Exact duplicate records within a delivery contribute once to Silver.
- Conflicting records with the same observation key and delivery are
  quarantined for investigation; do not choose a winner arbitrarily.
- Different deliveries are resolved using the approved delivery-selection
  policy before aggregation.

## Invalid records and schema changes

Reject a file from processing if required columns are missing or their
types cannot be interpreted safely.

Quarantine records with:
- Missing observation time, delivery date, extraction time, or row_key
- Invalid timestamps or inconsistent row_key components
- Nonpositive screens or camera_windows
- Negative or noninteger supporting window counts
- Supporting window counts greater than camera_windows
- Negative face-count or dwell measurements
- Head-pose or gaze values outside 0–1
- Nonfinite numerical measurements, excluding values represented as NULL
- Zero dwell/gaze windows with a populated corresponding mean
- Positive dwell/gaze windows with a missing corresponding mean

Retain missing geographic fields and flag them as unknown.

Unexpected columns or new venue categories trigger review. Do not silently
discard fields or assume the currently observed nine categories are permanent.

Quarantine records must retain the original values, source identity,
and rejection reasons. Raw files are never edited to fix errors.