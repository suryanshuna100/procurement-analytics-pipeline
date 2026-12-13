"""Silver layer: bronze snapshot of one date -> quarantine -> transform -> dedup -> write to silver.

    python -m src.silver.silver_processing --processing-date 2026-12-01
    python -m src.silver.silver_processing --processing-date 2026-12-01 --tables ekko ekpo

Backfills must run dates IN ORDER (Dec 1, 2, 3 ...). Reruns are safe in any order:
write_silver never lets an older snapshot overwrite a newer one.
"""
from datetime import datetime
from uuid import uuid4

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from resources.dev.config import bronze_root, silver_root, quarantine_path, ops_path, SAP_TABLES
from resources.dev.config import processing_date as default_processing_date
from resources.dev.silver_config import SILVER_SPECS
from src.silver.dedup import deduplicate, silver_key_columns
from src.silver.keys import bronze_keys
from src.silver.quarantine import split_quarantine, write_quarantine
from src.silver.transform import apply_silver_spec
from src.silver.write import write_silver
from utility.cli import parse_args
from utility.logging_config import logger
from utility.run_log import build_log_row, write_run_log
from utility.spark_session import spark_session


def process_table(spark: SparkSession, table: str, processing_date: str) -> dict:
    """All silver steps for one table and one date. Returns counts for the run log."""
    spec = SILVER_SPECS[table]
    load_type = SAP_TABLES[table]["load_type"]
    required_keys, all_keys = bronze_keys(table)
    silver_keys = silver_key_columns(spec, all_keys)
    target = f"{silver_root}/{table}"

    # 1. Read this date's bronze snapshot (partition filter on the table root)
    bronze = (spark.read.format("delta").load(f"{bronze_root}/{table}")
                   .filter(F.col("snapshot_date") == F.to_date(F.lit(processing_date))))
    bronze_count = bronze.count()
    if bronze_count == 0:
        raise ValueError(f"No bronze rows for {table} on {processing_date}: run bronze first")

    # 2. Quarantine broken rows (missing required key, unparseable value)
    good, quarantine = split_quarantine(bronze, table, spec, required_keys)
    write_quarantine(spark, quarantine, quarantine_path, table, processing_date)
    quarantine_count = quarantine.count()

    # 3. Transform (parse + rename), 4. deduplicate (one row per key)
    clean = deduplicate(apply_silver_spec(good, spec), silver_keys)
    clean_count = clean.count()
    duplicate_count = bronze_count - quarantine_count - clean_count

    # 5. Write by load type: full = replace, incremental = MERGE, append = insert-only MERGE
    commit = write_silver(spark, clean, target, silver_keys, load_type, processing_date)
    silver_total = spark.read.format("delta").load(target).count()

    logger.info("Silver %s %s [%s] | bronze=%s quarantine=%s duplicates=%s to_silver=%s | %s v%s | silver now %s",
                table, processing_date, load_type, bronze_count, quarantine_count, duplicate_count,
                clean_count, commit["operation"], commit["version"], silver_total)

    # Shaped for run_log (same keys bronze uses)
    return {
        "src_count": bronze_count,
        "written": clean_count,
        "live": silver_total,
        "num_files": int(commit["metrics"].get("numFiles", commit["metrics"].get("numTargetFilesAdded", 0))),
        "version": commit["version"],
        "quarantined": quarantine_count,
        "duplicates": duplicate_count,
        "operation": commit["operation"],
    }


def main() -> None:
    args = parse_args("Build silver tables from one bronze snapshot date",
                      default_processing_date, list(SAP_TABLES))
    processing_date = args.processing_date
    tables = args.tables or list(SAP_TABLES)
    run_id = str(uuid4())
    logger.info("Silver run %s started | date=%s | tables=%s", run_id, processing_date, tables)

    results, failed, log_rows = {}, {}, []
    log_ok = True
    spark = spark_session("sap_silver", use_delta=True)
    try:
        for table in tables:
            started_at = datetime.now()
            try:
                results[table] = process_table(spark, table, processing_date)
                log_rows.append(build_log_row(run_id, "silver", table, processing_date, "SUCCESS",
                                              started_at, datetime.now(), result=results[table]))
            except Exception as e:
                logger.exception("Silver failed for %s on %s", table, processing_date)
                failed[table] = str(e)
                log_rows.append(build_log_row(run_id, "silver", table, processing_date, "FAILED",
                                              started_at, datetime.now(), error=str(e)))

        try:
            write_run_log(spark, log_rows, f"{ops_path}/run_log")
        except Exception:
            logger.exception("Silver run %s: could not write run log", run_id)
            log_ok = False
    finally:
        spark.stop()

    logger.info("Silver run %s done | loaded=%s | failed=%s | run_log=%s",
                run_id, len(results), sorted(failed) or "none", "ok" if log_ok else "FAILED")

    if failed or not log_ok:
        problems = []
        if failed:
            problems.append(f"{len(failed)} table(s) failed: {sorted(failed)}")
        if not log_ok:
            problems.append("run log write failed")
        raise RuntimeError(f"Silver run {run_id}: " + "; ".join(problems))


if __name__ == "__main__":
    main()