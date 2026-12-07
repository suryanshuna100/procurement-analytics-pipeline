
import os
import argparse
from datetime import datetime
from uuid import uuid4

from delta import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from utility.spark_session import spark_session
from utility.logging_config import logger
from utility.column_rename import rename_columns
from resources.dev.config import sap_landing_path, bronze_path, po_mandatory_columns
from resources.dev.config import processing_date as default_processing_date

def valid_date(value: str) -> str:
    """Accept only YYYY-MM-DD so a bad value never reaches a path or replaceWhere."""
    try:
        return datetime.strptime(value, "%Y-%m-%d").strftime("%Y-%m-%d")
    except ValueError:
        raise argparse.ArgumentTypeError(f"Invalid date '{value}', expected YYYY-MM-DD")


def parse_args(default_date: str) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Load PO data from landing to bronze Delta table")
    parser.add_argument(
        "--processing-date",
        type=valid_date,
        default=default_date,
        help="Snapshot date to process, YYYY-MM-DD",
    )
    return parser.parse_args()

def check_success_file(path: str) -> None:
    success_file = os.path.join(path, "_SUCCESS")
    if not os.path.exists(success_file):
        logger.error("Completeness check failed: %s not found", success_file)
        raise FileNotFoundError(f"Completeness check failed: {success_file} not found")
    logger.info("Completeness check passed: %s", success_file)


def read_landing(spark: SparkSession, path: str) -> DataFrame:
    df = (
        spark.read
        .option("header", True)
        .csv(path)
        .select("*", F.col("_metadata.file_path").alias("source_file"))
        # _metadata.file_path gives the source file path for each individual record.
    )

    #inputFiles() returns the list of files associated with a DataFrame.
    files = df.inputFiles()
    logger.info("Found %s input file(s) in %s", len(files), path)
    for f in files:
        logger.info("Input file: %s", f)
    return df


def validate_columns(df: DataFrame, mandatory: list[str]) -> DataFrame:
    missing = [c for c in mandatory if c not in df.columns]
    if missing:
        logger.error("Missing mandatory columns: %s", missing)
        raise ValueError(f"Missing mandatory columns: {missing}")

    extra = [c for c in df.columns if c not in mandatory and c != "source_file"]
    if extra:
        logger.warning("Dropping unexpected columns: %s", extra)

    return df.select(*mandatory, "source_file")

def add_audit_columns(df: DataFrame, run_id: str, processing_date: str) -> DataFrame:
    return (
        df
        .withColumn("run_id", F.lit(run_id))
        .withColumn("ingest_ts", F.current_timestamp())
        .withColumn("snapshot_date", F.to_date(F.lit(processing_date)))
    )

def write_bronze(spark: SparkSession, df: DataFrame, bronze_path: str, processing_date: str) -> None:
    writer = df.write.format("delta").mode("overwrite")

    if DeltaTable.isDeltaTable(spark, bronze_path):
        logger.info("Table exists: replacing snapshot_date=%s only", processing_date)
        writer.option("replaceWhere", f"snapshot_date = '{processing_date}'").save(bronze_path)
    else:
        logger.info("Table not found: creating it, partitioned by snapshot_date")
        writer.partitionBy("snapshot_date").save(bronze_path)

def reconcile(spark: SparkSession, bronze_path: str, processing_date: str, src_count: int) -> dict:
    last_commit = DeltaTable.forPath(spark, bronze_path).history(1).first()
    metrics = last_commit["operationMetrics"]
    written = int(metrics["numOutputRows"])

    live = (
        spark.read.format("delta").load(bronze_path)
        .filter(F.col("snapshot_date") == F.to_date(F.lit(processing_date)))
        .count()
    )

    logger.info("Reconcile %s | source=%s written=%s live=%s files=%s",
                processing_date, src_count, written, live, metrics["numFiles"])

    if not (src_count == written == live):
        raise RuntimeError(
            f"Bronze reconciliation failed for {processing_date}: "
            f"source={src_count}, written={written}, live={live}"
        )

    return {
        "version": last_commit["version"],
        "src_count": src_count,
        "written": written,
        "live": live,
        "num_files": int(metrics["numFiles"]),
    }

def main() -> None:
    args = parse_args(default_processing_date)
    processing_date = args.processing_date
    run_id = str(uuid4())
    logger.info("Run %s started | processing_date=%s", run_id, processing_date)

    path = os.path.join(sap_landing_path, f"dt={processing_date}")
    check_success_file(path)

    spark = spark_session("po_data_bronze_layer", use_delta=True)
    try:
        df = read_landing(spark, path)
        df = validate_columns(df, po_mandatory_columns)
        df = rename_columns(df)
        df = add_audit_columns(df, run_id, processing_date)

        src_count = df.count()
        write_bronze(spark, df, bronze_path, processing_date)
        result = reconcile(spark, bronze_path, processing_date, src_count)
        logger.info("Run %s finished: %s", run_id, result)
    except Exception:
        logger.exception("Run %s failed for %s", run_id, processing_date)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

