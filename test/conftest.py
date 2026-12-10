import os
import sys

import pytest
from pyspark.sql import SparkSession

os.environ["PYSPARK_PYTHON"] = sys.executable          # Python used for worker processes
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable   # Python used for the driver


@pytest.fixture(scope="session")
def spark():
    spark = SparkSession.builder.master("local[1]").appName("tests").getOrCreate()
    yield spark
    spark.stop()