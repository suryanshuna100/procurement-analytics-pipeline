from datetime import date

import pytest
from pyspark.sql import functions as F

from utility.sap_parsing import parse_sap_date


@pytest.mark.parametrize("raw, expected", [
    ("20260901", date(2026, 9, 1)),    # normal SAP date
    ("00000000", None),                # SAP's "no date"
    ("", None),                        # empty
    ("   ", None),                     # only spaces
    (None, None),                      # null
    ("20261345", None),                # impossible date: null, not a crash
    (" 20260901 ", date(2026, 9, 1)),  # spaces around a valid date
])
def test_parse_sap_date(spark, raw, expected):
    df = spark.createDataFrame([(raw,)], "raw string")
    result = df.select(parse_sap_date(F.col("raw")).alias("d")).first()["d"]
    assert result == expected