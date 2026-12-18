"""Shared schema and row validation for audience profiling and Silver ingestion."""

KEY = ["hour_start", "country", "state", "city", "venue_category"]
COUNTS = ["screens", "camera_windows", "dwell_capped_windows",
          "head_pose_index_windows", "gaze_pct_windows"]
MEANS = ["face_count_mean", "dwell_capped_ms_mean",
         "head_pose_index_mean", "gaze_pct_mean"]
EXPECTED_COLUMNS = KEY + COUNTS + MEANS + ["delivery_date", "extracted_at", "row_key"]
WEIGHTS = dict(zip(MEANS, ["camera_windows", "dwell_capped_windows",
                         "camera_windows", "gaze_pct_windows"]))


def schema_findings(df):
    """Compare Spark types with the contract without casting source values."""
    from pyspark.sql import types as T
    fields = {field.name: field.dataType for field in df.schema}
    missing = sorted(set(EXPECTED_COLUMNS) - set(fields))
    unexpected = sorted(set(fields) - set(EXPECTED_COLUMNS))
    type_issues = {}
    for name, dtype in fields.items():
        if name in KEY[1:] + ["row_key"]:
            valid = isinstance(dtype, T.StringType)
        elif name in ["hour_start", "extracted_at"]:
            valid = isinstance(dtype, T.TimestampType)
        elif name == "delivery_date":
            valid = isinstance(dtype, T.DateType)
        elif name in COUNTS:
            # Spark can expose unsigned Parquet counts as scale-zero decimals.
            valid = isinstance(dtype, (T.ByteType, T.ShortType, T.IntegerType, T.LongType))
            valid = valid or (isinstance(dtype, T.DecimalType) and dtype.scale == 0)
        elif name in MEANS:
            valid = isinstance(dtype, T.NumericType)
        else:
            continue
        if not valid:
            type_issues[name] = dtype.simpleString()

    return missing, unexpected, type_issues


def validation_rules():
    """Build named boolean checks; True means a row violates that rule.

    Keep these expressions shared with the profiler so the report and Silver
    builder enforce the same interpretation. NULL measurements remain NULL.
    """
    from pyspark.sql import functions as F
    rules = {}
    for name in ["hour_start", "delivery_date", "extracted_at", "row_key"] + COUNTS:
        rules[f"missing_{name}"] = F.col(name).isNull()
    rules["missing_head_pose_index_mean"] = F.col("head_pose_index_mean").isNull()
    rules["empty_row_key"] = F.length(F.trim(F.col("row_key"))) == 0
    rules["hour_not_aligned"] = F.col("hour_start") != F.date_trunc("hour", "hour_start")

    # Rebuild the publisher's key in the UTC session. Missing location parts
    # become empty components so they match the documented serialization.
    serialized_key = F.concat_ws(
        "|", F.date_format("hour_start", "yyyy-MM-dd HH:mm:ss"),
        *[F.coalesce(F.col(name), F.lit("")) for name in KEY[1:]],
    )
    rules["row_key_mismatch"] = ~F.col("row_key").eqNullSafe(serialized_key)
    for name in COUNTS:
        rules[f"invalid_{name}_range"] = F.col(name) <= 0 if name in COUNTS[:2] else F.col(name) < 0
        if name not in COUNTS[:2]:
            rules[f"{name}_exceeds_camera_windows"] = F.col(name) > F.col("camera_windows")
    rules["screens_exceed_camera_windows"] = F.col("screens") > F.col("camera_windows")

    # Track missing means separately from NaN/infinity. Only finite measurements
    # contribute to reported ranges and to their metric's supporting weight sum.
    finite = {}
    for name in MEANS:
        value = F.col(name).cast("double")
        nonfinite = F.isnan(value) | (F.abs(value) == F.lit(float("inf")))
        finite[name] = value.isNotNull() & ~nonfinite
        rules[f"nonfinite_{name}"] = nonfinite
        rules[f"negative_{name}"] = value < 0
        if name in ["head_pose_index_mean", "gaze_pct_mean"]:
            rules[f"{name}_above_one"] = value > 1

    # Dwell and gaze must agree with their own observation counts: zero eligible
    # windows imply a missing mean, while positive counts should provide a mean.
    for mean, windows in [("dwell_capped_ms_mean", "dwell_capped_windows"),
                          ("gaze_pct_mean", "gaze_pct_windows")]:
        rules[f"{mean}_without_windows"] = (F.col(windows) == 0) & F.col(mean).isNotNull()
        rules[f"{mean}_missing_with_windows"] = (F.col(windows) > 0) & F.col(mean).isNull()

    return rules, finite


def validate_and_split(df):
    """Return accepted unique rows, original quarantined rows, and row accounting.

    Invalid copies are all retained in quarantine. Only exact copies of valid,
    nonconflicting records are removed from Silver. Thus every source row has
    exactly one outcome: accepted, quarantined, or a valid duplicate copy.
    """
    from functools import reduce
    from pyspark.sql import functions as F

    missing, unexpected, types = schema_findings(df)
    if missing or unexpected or types:
        raise ValueError(f"Schema requires review: missing={missing}, extra={unexpected}, types={types}")

    # Count distinct full records for each observation key, including NULL keys.
    unique = df.dropDuplicates()
    conflicts = (unique.groupBy("delivery_date", *KEY).count()
                 .filter(F.col("count") > 1).drop("count")
                 .withColumn("_conflict", F.lit(True)))
    left, right = df.alias("source"), conflicts.alias("conflicts")
    equality = reduce(lambda a, b: a & b, [left[c].eqNullSafe(right[c])
                      for c in ["delivery_date", *KEY]])
    tagged = left.join(right, equality, "left").select("source.*", "conflicts._conflict")
    rules, _ = validation_rules()
    rules["conflicting_observation_key"] = F.coalesce(F.col("_conflict"), F.lit(False))
    reasons = F.array_compact(F.array(*[F.when(condition, F.lit(name))
                                      for name, condition in rules.items()]))
    tagged = tagged.withColumn("_validation_errors", reasons).drop("_conflict")
    quarantined = tagged.filter(F.size("_validation_errors") > 0)
    valid = tagged.filter(F.size("_validation_errors") == 0).drop("_validation_errors")
    accepted = valid.dropDuplicates()
    counts = {"source_rows": df.count(), "accepted_rows": accepted.count(),
              "quarantined_rows": quarantined.count(),
              "duplicate_extra_rows": valid.count() - accepted.count()}
    if counts["source_rows"] != sum(counts[c] for c in
            ["accepted_rows", "quarantined_rows", "duplicate_extra_rows"]):
        raise RuntimeError("Source row accounting did not reconcile")
    return accepted, quarantined, counts
