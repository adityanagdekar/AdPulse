"""Verify local Spark SQL against one original audience Parquet file."""

import argparse
import logging
from pathlib import Path


LOGGER = logging.getLogger(__name__)
PROJECT_ROOT = Path(__file__).resolve().parents[3]
SOURCE_DIRECTORY = PROJECT_ROOT / "data" / "raw" / "public_attention_city_venue_hourly"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input-file",
        type=Path,
        help="Parquet file to check; defaults to the first source file by filename.",
    )
    args = parser.parse_args()

    input_file = args.input_file
    if input_file is None:
        # getting all the parquet files
        files = sorted(SOURCE_DIRECTORY.glob("*.parquet"))

        # checking if files are present or not
        if not files:
            parser.error(f"No Parquet files found in {SOURCE_DIRECTORY}")

        # selecting the 1st file as we are going to run this spark sql code for only 1 file
        input_file = files[0]
    if not input_file.is_file() or input_file.suffix.lower() != ".parquet":
        parser.error(f"Expected an existing Parquet file: {input_file}")

    # Import after argument validation so --help does not load Spark.
    from pyspark.sql import SparkSession

    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    LOGGER.info("Reading one source file: %s", input_file.resolve())
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("adpulse-runtime-check")
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        spark.read.parquet(str(input_file.resolve())).createOrReplaceTempView("audience")
        spark.sql(
            """
            SELECT venue_category,
                   SUM(camera_windows) AS observation_windows
            FROM audience
            GROUP BY venue_category
            ORDER BY observation_windows DESC, venue_category ASC
            """
        ).show(truncate=False)
        LOGGER.info("Spark SQL runtime check completed successfully.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
