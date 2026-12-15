
"""Reconciliation: prove every row is accounted for from landing to silver.

Checks (expected vs actual, always from two DIFFERENT sources):
  1 LANDING_EQ_BRONZE          per table x date: landing CSV rows   vs bronze partition rows
  2 BRONZE_EQ_SILVER_INPUT     per table x date: bronze rows now    vs rows the latest silver run read
  3 BRONZE_BALANCE             per table x date: bronze rows        vs quarantined + duplicates + to_silver
                               (duplicates recomputed here from bronze, not taken from silver)
  4 SILVER_KEYS_EQ_BRONZE_KEYS per table:        distinct good bronze keys vs rows in silver now
"""
import os
from datetime import datetime

from delta import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, LongType,
                               DateType, TimestampType)

from resources.dev.config import (SAP_TABLES, sap_landing_path, bronze_root, silver_root,
                                  quarantine_path, ops_path)
from resources.dev.silver_config import SILVER_SPECS
from src.silver.keys import bronze_keys
from src.silver.quarantine import split_quarantine
from utility.logging_config import logger

RECON_RESULTS_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("check_date", DateType(), False),
    StructField("table_name", StringType(), False),
    StructField("check_name", StringType(), False),
    StructField("expected", LongType(), True),      # null = could not be measured
    StructField("actual", LongType(), True),
    StructField("diff", LongType(), True),          # actual - expected
    StructField("status", StringType(), False),     # MATCH / MISMATCH / MISSING
    StructField("detail", StringType(), True),
    StructField("checked_at", TimestampType(), False),
])

# ---------------------------------------------------------------- helpers
def result(run_id: str, check_date: str, table: str, check_name: str,
           expected: int | None, actual: int | None, detail: str | None = None) -> dict:
    """One recon_results row. Pure Python: easy to unit test."""
    if expected is None or actual is None:
        status, diff = "MISSING", None
    else:
        diff = actual - expected
        status = "MATCH" if diff == 0 else "MISMATCH"
    return {
        "run_id": run_id,
        "check_date": datetime.strptime(check_date, "%Y-%m-%d").date(),
        "table_name": table,
        "check_name": check_name,
        "expected": expected,
        "actual": actual,
        "diff": diff,
        "status": status,
        "detail": detail,
        "checked_at": datetime.now(),
    }

def latest_runs(spark: SparkSession, layer: str) -> DataFrame:
    """Latest SUCCESS run_log row per table x date (reruns append extra rows)."""
    w = Window.partitionBy("table_name", "processing_date").orderBy(F.col("finished_at").desc())
    return (spark.read.format("delta").load(f"{ops_path}/run_log")
            .filter((F.col("layer") == layer) & (F.col("status") == "SUCCESS"))
            .withColumn("_rn", F.row_number().over(w))
            .filter(F.col("_rn") == 1)
            .drop("_rn"))

def count_landing(spark: SparkSession, table: str, check_date: str) -> int | None:
    """Rows in the landing CSV files for one table and date; None if the folder is missing."""
    path = f"{sap_landing_path}/{table}/dt={check_date}"
    if not os.path.exists(path):
        return None
    return spark.read.option("header", True).csv(path).count()


def good_rows(bronze: DataFrame, table: str) -> DataFrame:
    """Bronze rows that pass quarantine (same rules silver uses)."""
    required, _ = bronze_keys(table)
    good, _ = split_quarantine(bronze, table, SILVER_SPECS[table], required)
    return good

def distinct_keys(df: DataFrame, table: str) -> int:
    """Number of distinct keys, trimmed like silver's 'string' parser does."""
    _, all_keys = bronze_keys(table)
    return df.select(*[F.trim(F.col(k)).alias(k) for k in all_keys]).distinct().count()

def count_quarantined(spark: SparkSession, table: str, check_date: str) -> int:
    if not DeltaTable.isDeltaTable(spark, quarantine_path):
        return 0
    return (spark.read.format("delta").load(quarantine_path)
            .filter((F.col("table_name") == table) &
                    (F.col("snapshot_date") == F.to_date(F.lit(check_date))))
            .count())

# ---------------------------------------------------------------- checks
def day_checks(spark: SparkSession, table: str, check_date: str,
               silver_runs: DataFrame, run_id: str) -> tuple[list[dict], int]:
    """Checks 1-3 for one table and one date. Returns (results, bronze row count)."""
    bronze = (spark.read.format("delta").load(f"{bronze_root}/{table}")
              .filter(F.col("snapshot_date") == F.to_date(F.lit(check_date))))
    bronze_rows = bronze.count()
    landing_rows = count_landing(spark, table, check_date)

    run = (silver_runs
           .filter((F.col("table_name") == table) &
                   (F.col("processing_date") == F.to_date(F.lit(check_date))))
           .select("src_count", "written").first())
    silver_input = run["src_count"] if run else None
    to_silver = run["written"] if run else None

    quarantined = count_quarantined(spark, table, check_date)
    good = good_rows(bronze, table)
    duplicates = good.count() - distinct_keys(good, table)      # recomputed, not from silver
    balance = quarantined + duplicates + to_silver if to_silver is not None else None

    return [
        result(run_id, check_date, table, "LANDING_EQ_BRONZE", landing_rows, bronze_rows,
               "landing CSV rows vs bronze partition rows"),
        result(run_id, check_date, table, "BRONZE_EQ_SILVER_INPUT", bronze_rows, silver_input,
               "bronze rows now vs rows the latest silver run read"),
        result(run_id, check_date, table, "BRONZE_BALANCE", bronze_rows, balance,
               f"quarantined={quarantined} duplicates={duplicates} to_silver={to_silver}"),
    ], bronze_rows


def silver_check(spark: SparkSession, table: str, check_date: str, run_id: str) -> dict:
    """Check 4: rows in silver now = distinct good keys bronze has delivered."""
    silver = spark.read.format("delta").load(f"{silver_root}/{table}")
    cutoff = silver.agg(F.max("snapshot_date")).first()[0]      # newest snapshot silver holds
    if cutoff is None:
        return result(run_id, check_date, table, "SILVER_KEYS_EQ_BRONZE_KEYS", None, 0, "silver is empty")
    silver_rows = silver.count()

    load_type = SAP_TABLES[table]["load_type"]
    bronze = spark.read.format("delta").load(f"{bronze_root}/{table}")
    if load_type == "full":
        bronze = bronze.filter(F.col("snapshot_date") == F.lit(cutoff))   # only the latest snapshot
        rule = f"full: bronze snapshot = {cutoff}"
    else:
        bronze = bronze.filter(F.col("snapshot_date") <= F.lit(cutoff))   # every delivery so far
        rule = f"{load_type}: bronze snapshots <= {cutoff}"

    expected = distinct_keys(good_rows(bronze, table), table)
    return result(run_id, check_date, table, "SILVER_KEYS_EQ_BRONZE_KEYS", expected, silver_rows, rule)


# ---------------------------------------------------------------- write
def write_recon_results(spark: SparkSession, results: list[dict], path: str,
                        check_date: str) -> int | None:
    """Replace this date's results (idempotent). Returns the new Delta version."""
    if not results:
        return None
    df = spark.createDataFrame(results, schema=RECON_RESULTS_SCHEMA).coalesce(1)
    writer = df.write.format("delta").mode("overwrite")
    if DeltaTable.isDeltaTable(spark, path):
        writer.option("replaceWhere", f"check_date = '{check_date}'").save(path)
    else:
        writer.partitionBy("check_date").save(path)
    version = DeltaTable.forPath(spark, path).history(1).first()["version"]
    logger.info("Recon results: wrote %s check(s) for %s (v%s)", len(results), check_date, version)
    return version