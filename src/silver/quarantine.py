from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from delta import DeltaTable

from src.silver.transform import PARSERS
from utility.sap_parsing import SAP_EMPTY_DATE, SAP_TIMESTAMP_FORMAT_EMPTY_DATE
from utility.logging_config import logger

SAP_EMPTY_VALUES = [SAP_EMPTY_DATE, SAP_TIMESTAMP_FORMAT_EMPTY_DATE]
REASONS_COL = "_reject_reasons"


def _has_content(col: Column) -> Column:
    """True when the raw value is a real value (not null, blank or an SAP 'empty' marker)."""
    raw = F.trim(col)
    return raw.isNotNull() & (raw != "") & (~raw.isin(SAP_EMPTY_VALUES))


def add_reject_reasons(df: DataFrame, spec: list[tuple[str, str, str]], keys: list[str]) -> DataFrame:
    """Add an array column listing everything wrong with each row (empty array = good row)."""
    reasons = []

    # 1. Primary key must be present
    for k in keys:
        key = F.trim(F.col(k))
        reasons.append(F.when(key.isNull() | (key == ""), F.lit(f"missing key: {k}")))

    # 2. A value that was present must parse
    for bronze_col, _, parser in spec:
        if parser in ("string", "flag"):          # these can't fail
            continue
        failed = _has_content(F.col(bronze_col)) & PARSERS[parser](F.col(bronze_col)).isNull()
        reasons.append(
            F.when(failed, F.concat(F.lit(f"cannot parse {bronze_col} as {parser}: '"),
                                    F.col(bronze_col), F.lit("'")))
        )

    return df.withColumn(REASONS_COL, F.array_compact(F.array(*reasons)))


def split_quarantine(df: DataFrame, table: str, spec: list[tuple[str, str, str]],
                     keys: list[str]) -> tuple[DataFrame, DataFrame]:
    """Split bronze rows into (good rows for silver, quarantine rows)."""
    bronze_cols = df.columns
    flagged = add_reject_reasons(df, spec, keys)

    good = flagged.filter(F.size(REASONS_COL) == 0).drop(REASONS_COL)

    quarantine = (
        flagged.filter(F.size(REASONS_COL) > 0)
        .select(
            F.lit(table).alias("table_name"),
            F.col("snapshot_date"),
            F.col("run_id"),
            F.concat_ws("; ", REASONS_COL).alias("reject_reason"),
            F.to_json(F.struct(*bronze_cols)).alias("raw_record"),
            F.current_timestamp().alias("quarantined_at"),
        )
    )
    return good, quarantine


def write_quarantine(spark: SparkSession, quarantine: DataFrame, path: str,
                     table: str, processing_date: str) -> None:
    """Replace this table's quarantine rows for this date (idempotent on rerun)."""
    writer = quarantine.write.format("delta").mode("overwrite")
    if DeltaTable.isDeltaTable(spark, path):
        writer.option("replaceWhere",
                      f"table_name = '{table}' AND snapshot_date = '{processing_date}'").save(path)
    else:
        writer.save(path)
    logger.info("Quarantine: %s rows for %s %s", quarantine.count(), table, processing_date)