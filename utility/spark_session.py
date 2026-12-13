import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
# import findspark
# findspark.init()  # needs SPARK_HOME; remove this and the import if you installed pyspark with pip

from pyspark.sql import SparkSession
from utility.logging_config import logger

if os.name == "nt":
    hadoop_home = os.getenv("HADOOP_HOME", r"C:\hadoop")
    os.environ["HADOOP_HOME"] = hadoop_home
    os.environ["PATH"] = hadoop_home + r"\bin;" + os.environ["PATH"]

def spark_session(app_name="procurement_platform", extra_jars=None, use_delta=True):
    """Create (or reuse) the one local Spark session used by the whole project."""
    builder = (
        SparkSession.builder
        .master("local[*]")
        .appName(app_name)
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "16"))
        .config("spark.sql.session.timeZone", "UTC")
    )

    # Optional extra jars, e.g. a JDBC driver. Not needed for this project, so none by default.
    if extra_jars:
        builder = builder.config("spark.driver.extraClassPath", os.pathsep.join(extra_jars))

    if use_delta:
        try:
            from delta import configure_spark_with_delta_pip
            builder = (
                builder
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                .config("spark.sql.catalog.spark_catalog",
                        "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            )
            spark = configure_spark_with_delta_pip(builder).getOrCreate()
        except ImportError:
            logger.warning("delta-spark not installed, continuing without Delta")
            spark = builder.getOrCreate()
    else:
        spark = builder.getOrCreate()

    spark.sparkContext.setLogLevel("WARN")  # reduce log verbosity
    logger.info("Spark session started: %s (version %s)", app_name, spark.version)
    return spark


#  