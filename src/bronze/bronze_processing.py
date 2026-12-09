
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
from resources.dev.config import sap_landing_path, bronze_root, SAP_TABLES, ops_path
from resources.dev.config import processing_date as default_processing_date
from utility.run_log import build_log_row, write_run_log

def valid_date(value: str) -> str:
    """Accept only YYYY-MM-DD so a bad value never reaches a path or replaceWhere."""
    try:
        return datetime.strptime(value, "%Y-%m-%d").strftime("%Y-%m-%d")
    except ValueError:
        raise argparse.ArgumentTypeError(f"Invalid date '{value}', expected YYYY-MM-DD")


def parse_args(default_date: str, table_names: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Load PO data from landing to bronze Delta table")
    parser.add_argument(
        "--processing-date",
        type=valid_date,
        default=default_date,
        help="Snapshot date to process, YYYY-MM-DD",
    )

    parser.add_argument(
        "--tables",
        nargs = "+",
        choices = table_names,
        help = "List of SAP tables to process, e.g. t001 t001k t001w t024 tcurr mara makt ekko ekpo",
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

def load_table(spark, table, cfg, processing_date, run_id):
    landing = os.path.join(sap_landing_path, table, f"dt={processing_date}")
    target = os.path.join(bronze_root, table)

    check_success_file(landing)
    df = read_landing(spark, landing)
    df = validate_columns(df, cfg["columns"])
    df = rename_columns(df)
    df = add_audit_columns(df, run_id, processing_date)
    src_count = df.count()
    write_bronze(spark, df, target, processing_date)
    return reconcile(spark, target, processing_date, src_count)

def main() -> None:
    args = parse_args(default_processing_date, list(SAP_TABLES))
    processing_date = args.processing_date
    tables = args.tables or list(SAP_TABLES)
    run_id = str(uuid4())
    logger.info("Run %s started | date=%s | tables=%s", run_id, processing_date, tables)

    results, failed, log_rows = {}, {}, []
    log_ok = True
    spark = spark_session("sap_bronze", use_delta=True)
    try:
        for table in tables:
            started_at = datetime.now()
            try:
                results[table] = load_table(spark, table, SAP_TABLES[table], processing_date, run_id)
                logger.info(f"loaded {table} for {processing_date} | {results[table]}")
                log_rows.append(build_log_row(run_id, "bronze", table, processing_date, "success",
                                               started_at, datetime.now(), results[table]))
            except Exception as e:
                logger.exception("Run %s failed for %s", table, processing_date)
                failed[table] = str(e)
                log_rows.append(build_log_row(run_id, "bronze", table, processing_date, "failed",
                                               started_at, datetime.now(), error=str(e)))

        try:
            write_run_log(spark, log_rows, os.path.join(ops_path, "run_log"))
        except Exception as e:
            logger.exception("Run %s failed to write run log", run_id)
            log_ok = False
    finally:
        spark.stop()
    logger.info("Run %s done | loaded=%s | failed=%s | run_log=%s",
            run_id, len(results), sorted(failed) or "none", "ok" if log_ok else "FAILED")
    if failed or not log_ok:
        problems = []
        if failed:
            problems.append(f"{len(failed)} table(s) failed: {sorted(failed)}")
        if not log_ok:
            problems.append("run log write failed")
        raise RuntimeError(f"Run {run_id}: " + "; ".join(problems))


if __name__ == "__main__":
    main()

