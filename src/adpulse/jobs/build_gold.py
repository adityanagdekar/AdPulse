"""Build and verify a daily city–venue summary from the active Silver day."""

import argparse
import copy
import hashlib
import json
import logging
import sys
import uuid
from datetime import date
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[3]
if __package__ in (None, ""):
    sys.path.insert(0, str(PROJECT_ROOT / "src"))

from adpulse.ingestion.manifest import load_manifest, manifest_lock, output_inventory, save_manifest
from adpulse.ingestion.profile_audience import sha256_file
from adpulse.jobs.build_silver import utc_now

GROUP_KEY = ["observation_date", "country", "state", "city", "venue_category"]
SUPPORT = ["camera_windows", "dwell_capped_windows", "head_pose_index_windows", "gaze_pct_windows"]
METRICS = {
    "attention": ("head_pose_index_mean", "camera_windows", "attention_mean"),
    "dwell": ("dwell_capped_ms_mean", "dwell_capped_windows", "dwell_ms_mean"),
    "gaze": ("gaze_pct_mean", "gaze_pct_windows", "gaze_share_mean"),
}


def gold_fingerprint() -> str:
    """Identify Gold logic and the local manifest/checksum helpers it relies on."""
    paths = [Path(__file__), PROJECT_ROOT / "src/adpulse/ingestion/manifest.py",
             PROJECT_ROOT / "src/adpulse/ingestion/profile_audience.py",
             PROJECT_ROOT / "src/adpulse/jobs/build_silver.py"]
    return hashlib.sha256("".join(sha256_file(path) for path in paths).encode()).hexdigest()


def daily_summary(silver):
    """Combine hourly records using each metric's own observation denominator.

    Numerators and denominators remain in Gold so future rollups can recombine
    them. Counts stay in their source numeric types; weighted sums use doubles.
    Unknown geography remains NULL and is grouped as unknown, not fabricated.
    """
    from pyspark.sql import functions as F

    frame = silver.withColumn("observation_date", F.to_date("hour_start"))
    aggregates = [F.count("*").alias("source_row_count"),
                  F.countDistinct("hour_start").alias("observed_hour_count"),
                  F.sum("screens").alias("screen_hours")]
    aggregates += [F.sum(name).alias(name) for name in SUPPORT]
    for metric, (mean, weight, _) in METRICS.items():
        value = F.col(mean).cast("double")
        eligible = (value.isNotNull() & ~F.isnan(value) &
                    (F.abs(value) != F.lit(float("inf"))) & (F.col(weight) > 0))
        # Missing means contribute neither a value nor their weight. A zero
        # numerator is useful for rollups, but zero support still yields NULL mean.
        aggregates += [F.sum(F.when(eligible, value * F.col(weight)).otherwise(0.0))
                       .alias(metric + "_weighted_sum"),
                       F.sum(F.when(eligible, F.col(weight)).otherwise(0))
                       .alias(metric + "_windows")]
    summary = frame.groupBy(*GROUP_KEY).agg(*aggregates)
    for metric, (_, _, output_mean) in METRICS.items():
        summary = summary.withColumn(output_mean, F.when(
            F.col(metric + "_windows") > 0,
            F.col(metric + "_weighted_sum") / F.col(metric + "_windows")))
    for metric in ["dwell", "gaze"]:
        summary = summary.withColumn(metric + "_window_coverage", F.when(
            F.col("camera_windows") > 0,
            F.col(metric + "_windows").cast("double") / F.col("camera_windows")))
    return summary


def verify_summary(silver, gold) -> dict:
    """Check every Gold group against independently expressed SQL over Silver.

    Counts must match exactly. Floating-point sums and means allow small absolute
    and relative rounding differences. NULL means must match NULL, never zero.
    """
    from functools import reduce
    from pyspark.sql import functions as F

    view = "gold_reference_" + uuid.uuid4().hex
    silver.createOrReplaceTempView(view)
    try:
        select = ["to_date(hour_start) AS observation_date", "country", "state", "city", "venue_category",
                  "count(*) AS source_row_count", "count(DISTINCT hour_start) AS observed_hour_count",
                  "sum(screens) AS screen_hours"]
        select += [f"sum({name}) AS {name}" for name in SUPPORT]
        float_columns = []
        for metric, (mean, weight, output_mean) in METRICS.items():
            # This reference uses SQL CASE expressions rather than the production
            # DataFrame aggregation. Tests additionally use hand-calculated values.
            condition = f"{mean} IS NOT NULL AND NOT isnan({mean}) AND abs({mean}) != CAST('Infinity' AS DOUBLE) AND {weight} > 0"
            numerator = f"sum(CASE WHEN {condition} THEN {mean} * {weight} ELSE 0.0 END)"
            denominator = f"sum(CASE WHEN {condition} THEN {weight} ELSE 0 END)"
            select += [f"{numerator} AS {metric}_weighted_sum", f"{denominator} AS {metric}_windows",
                       f"CASE WHEN {denominator} > 0 THEN {numerator} / {denominator} END AS {output_mean}"]
            float_columns += [metric + "_weighted_sum", output_mean]
            if metric in ["dwell", "gaze"]:
                select.append(f"CASE WHEN sum(camera_windows) > 0 THEN CAST({denominator} AS DOUBLE) / sum(camera_windows) END AS {metric}_window_coverage")
                float_columns.append(metric + "_window_coverage")
        reference = silver.sparkSession.sql(
            f"SELECT {', '.join(select)} FROM {view} GROUP BY to_date(hour_start), country, state, city, venue_category")
        if gold.groupBy(*GROUP_KEY).count().filter(F.col("count") != 1).limit(1).count():
            raise RuntimeError("Gold contains duplicate daily city–venue keys")
        expected = reference.withColumn("_present_expected", F.lit(True)).alias("expected")
        actual = gold.withColumn("_present_actual", F.lit(True)).alias("actual")
        keys_match = reduce(lambda a, b: a & b, [expected[c].eqNullSafe(actual[c]) for c in GROUP_KEY])
        compared = expected.join(actual, keys_match, "full")
        mismatches = [expected["_present_expected"].isNull(), actual["_present_actual"].isNull()]
        for name in reference.columns:
            if name in GROUP_KEY:
                continue
            a, b = actual[name], expected[name]
            if name in float_columns:
                close = (a == b) | (F.abs(a - b) <= F.lit(1e-10) + F.lit(1e-8) * F.abs(b))
                matches = (a.isNull() & b.isNull()) | (a.isNotNull() & b.isNotNull() & close)
            else:
                matches = a.eqNullSafe(b)
            mismatches.append(~F.coalesce(matches, F.lit(False)))
        if compared.filter(reduce(lambda a, b: a | b, mismatches)).limit(1).count():
            raise RuntimeError("Gold calculations do not reconcile with Silver")
        return {"status": "passed", "silver_rows": silver.count(), "gold_rows": gold.count(),
                "method": "per-group SQL reference; exact counts; tolerant floating-point comparison"}
    finally:
        silver.sparkSession.catalog.dropTempView(view)


def gold_outputs_match(record: dict) -> bool:
    """Reuse an existing Gold run only if its committed Parquet bytes still match."""
    try:
        return output_inventory(Path(record["gold_path"])) == record["gold_inventory"]
    except (OSError, ValueError, KeyError):
        return False


def run_gold(day: str, rebuild: bool = False, data_dir: Path = PROJECT_ROOT / "data") -> dict:
    """Read the approved Silver version and atomically publish one verified Gold run.

    Lock Silver first, then Gold. This prevents replacement of the upstream day
    while it is being summarized and serializes local Gold writers consistently.
    """
    silver_manifest = data_dir / "state/ingestion_manifest.json"
    gold_manifest = data_dir / "state/gold_manifest.json"
    with manifest_lock(silver_manifest), manifest_lock(gold_manifest):
        silver_state = load_manifest(silver_manifest)
        silver_id = silver_state["active_days"].get(day)
        if silver_id is None:
            raise ValueError(f"No successfully published Silver day for {day}")
        upstream = silver_state["runs"][silver_id]
        silver_path = Path(upstream["silver_path"])
        if output_inventory(silver_path) != upstream["silver_inventory"]:
            raise ValueError("Silver files changed; rebuild/repair Silver before Gold")
        contract = PROJECT_ROOT / "docs/DATASET.md"
        contract_hash = sha256_file(contract)
        if contract_hash != upstream["contract_sha256"]:
            raise ValueError("Contract changed since Silver validation; rebuild Silver first")
        signature = {"silver_run_id": silver_id, "silver_inventory": upstream["silver_inventory"],
                     "contract_sha256": contract_hash, "gold_pipeline_sha256": gold_fingerprint()}
        state = load_manifest(gold_manifest)
        old_id = state["active_days"].get(day)
        old = state["runs"].get(old_id) if old_id else None
        if old and all(old.get(k) == v for k, v in signature.items()) and gold_outputs_match(old) and not rebuild:
            return {"status": "skipped", "run_id": old_id, "gold_path": old["gold_path"], "verification": old["verification"]}

        run_id = uuid.uuid4().hex
        record = {**signature, "run_id": run_id, "observation_date": day,
                  "silver_path": str(silver_path), "delivery_date": upstream["delivery_date"],
                  "status": "running", "started_at_utc": utc_now()}
        state["runs"][run_id] = record
        save_manifest(gold_manifest, state)
        spark = None
        silver = None
        try:
            from pyspark.sql import SparkSession, functions as F
            spark = (SparkSession.builder.master("local[2]").appName("adpulse-build-gold")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
            spark.sparkContext.setLogLevel("WARN")
            silver = spark.read.parquet(str(silver_path)).cache()
            if silver.count() != upstream["counts"]["accepted_rows"]:
                raise RuntimeError("Silver row count does not match its published manifest")
            bad_day = ~F.to_date("hour_start").eqNullSafe(F.lit(day).cast("date"))
            bad_run = ~F.col("_pipeline_run_id").eqNullSafe(F.lit(silver_id))
            if silver.filter(bad_day | bad_run).limit(1).count():
                raise RuntimeError("Silver rows belong to another date or run")
            summary = daily_summary(silver)
            verification = verify_summary(silver, summary)
            # Preserve the upstream run explicitly; the new run ID identifies Gold.
            result = (summary.withColumn("_silver_run_id", F.lit(silver_id))
                      .withColumn("_gold_run_id", F.lit(run_id))
                      .withColumn("_contract_sha256", F.lit(contract_hash))
                      .withColumn("_delivery_date", F.lit(upstream["delivery_date"]).cast("date"))
                      .withColumn("_built_at_utc", F.lit(utc_now()).cast("timestamp")))
            path = (data_dir / "gold/daily_city_venue" / f"observation_date={day}" / f"run_id={run_id}").resolve()
            result.write.mode("errorifexists").parquet(str(path))
            stored = spark.read.parquet(str(path))
            verification = verify_summary(silver, stored)
            if stored.exceptAll(result).limit(1).count() or result.exceptAll(stored).limit(1).count():
                raise RuntimeError("Gold output changed during Parquet round trip")
            inventory = output_inventory(path)
            # Show analytical values alongside the final JSON run receipt. Keep
            # support counts visible: a high score from few windows is weak evidence.
            stored.select(*GROUP_KEY, "attention_mean", "dwell_ms_mean", "gaze_share_mean",
                          "camera_windows", "dwell_windows", "gaze_windows").orderBy(
                F.col("attention_mean").desc_nulls_last(), "country", "state", "city", "venue_category"
            ).show(20, truncate=False)
            silver.unpersist()
            silver = None
            spark.stop()
            spark = None
            if (output_inventory(silver_path) != upstream["silver_inventory"] or
                    sha256_file(contract) != contract_hash or gold_fingerprint() != signature["gold_pipeline_sha256"]):
                raise RuntimeError("Gold inputs or logic changed during processing")
            published = copy.deepcopy(state)
            published["runs"][run_id].update(status="succeeded", gold_path=str(path),
                                             gold_inventory=inventory, verification=verification,
                                             finished_at_utc=utc_now())
            published["active_days"][day] = run_id
            save_manifest(gold_manifest, published)
            return published["runs"][run_id]
        except Exception as error:
            record.update(status="failed", error=f"{type(error).__name__}: {error}", finished_at_utc=utc_now())
            save_manifest(gold_manifest, state)
            raise
        finally:
            if silver is not None:
                silver.unpersist()
            if spark is not None:
                spark.stop()


def main() -> None:
    """Accept a UTC observation date; resolve the Silver path from its manifest."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--observation-date", type=date.fromisoformat, required=True)
    parser.add_argument("--rebuild", action="store_true", help="Force a new Gold run even when unchanged")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    print(json.dumps(run_gold(args.observation_date.isoformat(), args.rebuild), indent=2))


if __name__ == "__main__":
    main()
