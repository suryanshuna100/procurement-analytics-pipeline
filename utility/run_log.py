from datetime import datetime
from pyspark.sql.types import StructType, StructField, StringType, LongType, DateType, TimestampType
from pyspark.sql import SparkSession
from utility.logging_config import logger

#-------run log ------------

RUN_LOG_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("layer", StringType(), False),
    StructField("table_name", StringType(), False),
    StructField("processing_date", DateType(), False),      # only once, as a real date
    StructField("status", StringType(), False),
    StructField("src_count", LongType(), True),             # True: empty on FAILED rows
    StructField("written", LongType(), True),
    StructField("live", LongType(), True),
    StructField("num_files", LongType(), True),
    StructField("delta_version", LongType(), True),
    StructField("error_message", StringType(), True),       # empty on SUCCESS rows
    StructField("started_at", TimestampType(), False),
    StructField("finished_at", TimestampType(), False),
])

def build_log_row(run_id: str, layer: str, table_name: str, processing_date: str,
                  status: str, started_at: datetime, finished_at: datetime,
                  result: dict | None = None, error: str | None = None) -> dict:
    """One run_log row for one table. result = reconcile() dict on success, None on failure."""
    return {
        "run_id": run_id,
        "layer": layer,                                      # a parameter: silver/gold reuse this
        "table_name": table_name,
        "processing_date": datetime.strptime(processing_date, "%Y-%m-%d").date(),   # .date()
        "status": status,
        "src_count": result["src_count"] if result else None,
        "written": result["written"] if result else None,
        "live": result["live"] if result else None,
        "num_files": result["num_files"] if result else None,
        "delta_version": result["version"] if result else None,   # key names differ: mapped explicitly
        "error_message": error,                               # already None on success
        "started_at": started_at,
        "finished_at": finished_at,
    }

def write_run_log(spark: SparkSession, log_rows: list[dict], path: str) -> None:
    """Append this run's rows to the run_log Delta table."""
    if not log_rows:
        return
    df = spark.createDataFrame(log_rows, schema=RUN_LOG_SCHEMA)
    df.write.format("delta").mode("append").save(path)
    logger.info("Run log: appended %s row(s) to %s", len(log_rows), path)
    


