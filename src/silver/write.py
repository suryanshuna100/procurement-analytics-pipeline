from delta import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from utility.logging_config import logger


def _merge_condition(keys: list[str]) -> str:
    """Null-safe key match: 't.po_number <=> s.po_number AND t.po_item <=> s.po_item'."""
    return " AND ".join(f"t.{k} <=> s.{k}" for k in keys)


def _last_commit(spark: SparkSession, path: str) -> dict:
    """Version, operation and metrics of the latest commit on a Delta table."""
    last = DeltaTable.forPath(spark, path).history(1).first()
    return {"version": last["version"], "operation": last["operation"],
            "metrics": dict(last["operationMetrics"])}


def write_silver(spark: SparkSession, df: DataFrame, path: str, keys: list[str],
                 load_type: str, processing_date: str) -> dict:
    """Write one day's clean, deduplicated rows into the silver table, by load type."""

    #First run: the table doesn't exist yet, so create it
    if not DeltaTable.isDeltaTable(spark, path): 
        df.write.format('delta').save(path)
        logger.info("Silver: created %s", path)
        return _last_commit(spark, path)

    if load_type == "full":
        # Guard: never replace silver with an OLDER snapshot than it already has
        latest = spark.read.format('delta').load(path).agg(F.max("snapshot_date")).first()[0]
        if latest is not None and str(latest) > processing_date:
            logger.warning("Silver: skip %s, it already has newer snapshot %s", path, latest)
            return {"version": None, "operation": "SKIPPED", "metrics": {}}
        df.write.format("delta").mode("overwrite").save(path)

    elif load_type == "incremental":
        (DeltaTable.forPath(spark, path).alias("t") #old table
            .merge(df.alias("s"), _merge_condition(keys)) #new table
            .whenMatchedUpdateAll(condition="s.snapshot_date >= t.snapshot_date")
            .whenNotMatchedInsertAll()
            .execute()
        )

    elif load_type =="append":
            (DeltaTable.forPath(spark, path).alias("t")
            .merge(df.alias("s"), _merge_condition(keys))
            .whenNotMatchedInsertAll()                                              # insert only
            .execute())

    else:
        raise ValueError(f"Unknown load_type '{load_type}' for {path}")

    return _last_commit(spark, path)