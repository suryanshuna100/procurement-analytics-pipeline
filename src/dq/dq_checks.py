"""DQ engine: run one rule from resources/dev/dq_rules.py and write the results."""
from datetime import datetime

from delta import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, LongType,
                               DoubleType, DateType, TimestampType)

from resources.dev.config import silver_root, bronze_root, quarantine_path
from utility.logging_config import logger

SAMPLE_SIZE = 5

# One row per rule per check_date in ops/dq_results
DQ_RESULTS_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("check_date", DateType(), False),
    StructField("rule_id", StringType(), False),
    StructField("table_name", StringType(), False),
    StructField("rule_type", StringType(), False),
    StructField("severity", StringType(), False),
    StructField("description", StringType(), True),
    StructField("rows_checked", LongType(), False),
    StructField("rows_failed", LongType(), False),
    StructField("failed_pct", DoubleType(), False),
    StructField("threshold_pct", DoubleType(), False),
    StructField("status", StringType(), False),          # PASS / WARN / FAIL
    StructField("sample_keys", StringType(), True),      # null when nothing failed
    StructField("checked_at", TimestampType(), False),
])


def read_silver(spark: SparkSession, table: str) -> DataFrame:
    """Current silver table, e.g. silver/sap/ekko."""
    return spark.read.format("delta").load(f"{silver_root}/{table}")


def _has_value(col_name: str):
    """True when the key column is a real value (not null, not blank)."""
    return F.col(col_name).isNotNull() & (F.trim(F.col(col_name)) != "")


def failed_rows(spark: SparkSession, rule: dict,
                check_date: str | None = None) -> tuple[DataFrame, DataFrame]:
    """(rows checked, rows failing) for one rule. Nothing is counted here."""
    if rule["type"] == "row":
        df = read_silver(spark, rule["table"])
        return df, df.filter(F.expr(rule["condition"]))

    if rule["type"] == "orphan":
        # 1. Only rows that HAVE a key can be orphans (null keys -> the *_MISSING rule)
       return find_orphans(read_silver(spark, rule["table"]),
                            read_silver(spark, rule["parent"]),
                            rule["fk"], rule["pk"])
    if rule["type"] == "ratio":
        # Today's load: bronze rows in vs quarantined rows for the same table and date
        day = F.to_date(F.lit(check_date))
        checked = (spark.read.format("delta").load(f"{bronze_root}/{rule['table']}")
                   .filter(F.col("snapshot_date") == day))
        failed = (spark.read.format("delta").load(quarantine_path)
                  .filter((F.col("table_name") == rule["table"]) & (F.col("snapshot_date") == day)))
        return checked, failed

    raise ValueError(f"{rule['rule_id']}: unknown rule type '{rule['type']}'")


def decide_status(failed_pct: float, threshold_pct: float, severity: str) -> str:
    """PASS if within tolerance; otherwise WARN (warn rules) or FAIL (error rules)."""
    if failed_pct <= threshold_pct:
        return "PASS"
    return "FAIL" if severity == "error" else "WARN"


def sample_keys(failed: DataFrame, key_cols: list[str], n: int = SAMPLE_SIZE) -> str | None:
    """A few failing keys as text, e.g. '4500000003, 4500000417'."""
    rows = failed.select(F.concat_ws("/", *key_cols).alias("k")).limit(n).collect()
    return ", ".join(r["k"] for r in rows) or None


def evaluate_rule(spark: SparkSession, rule: dict, key_cols: list[str],
                  run_id: str, check_date: str) -> dict:
    """Run one rule and return one dq_results row."""
    checked, failed = failed_rows(spark, rule, check_date)
    rows_checked = checked.count()
    rows_failed = failed.count()
    failed_pct = round(100.0 * rows_failed / rows_checked, 4) if rows_checked else 0.0

    # Quarantine rows have no key columns (the row is inside raw_record), so sample the reason
    sample_cols = ["reject_reason"] if rule["type"] == "ratio" else key_cols

    return {
        "run_id": run_id,
        "check_date": datetime.strptime(check_date, "%Y-%m-%d").date(),
        "rule_id": rule["rule_id"],
        "table_name": rule["table"],
        "rule_type": rule["type"],
        "severity": rule["severity"],
        "description": rule["description"],
        "rows_checked": rows_checked,
        "rows_failed": rows_failed,
        "failed_pct": failed_pct,
        "threshold_pct": float(rule["threshold_pct"]),
        "status": decide_status(failed_pct, rule["threshold_pct"], rule["severity"]),
        "sample_keys": sample_keys(failed, sample_cols) if rows_failed else None,
        "checked_at": datetime.now(),
    }


def write_dq_results(spark: SparkSession, results: list[dict], path: str,
                     check_date: str) -> int | None:
    """Replace this date's results (idempotent). Returns the new Delta version."""
    if not results:
        return None
    df = spark.createDataFrame(results, schema=DQ_RESULTS_SCHEMA).coalesce(1)
    writer = df.write.format("delta").mode("overwrite")
    if DeltaTable.isDeltaTable(spark, path):
        writer.option("replaceWhere", f"check_date = '{check_date}'").save(path)
    else:
        writer.partitionBy("check_date").save(path)
    version = DeltaTable.forPath(spark, path).history(1).first()["version"]
    logger.info("DQ results: wrote %s rule(s) for %s (v%s)", len(results), check_date, version)
    return version

def find_orphans(child: DataFrame, parent: DataFrame,
                 fk: list[str], pk: list[str]) -> tuple[DataFrame, DataFrame]:
    """(child rows that have a key, those with no parent). Pure: no file reads."""
    checked = child
    for c in fk:
        checked = checked.filter(_has_value(c))
    parent_keys = parent.select(*[F.col(p).alias(f) for p, f in zip(pk, fk)]).distinct()
    return checked, checked.join(parent_keys, on=fk, how="left_anti")