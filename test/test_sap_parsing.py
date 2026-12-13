from datetime import date, datetime
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from utility.sap_parsing import (
    parse_sap_date,
    parse_timestamp,
    parse_sap_inverted_date,
    parse_sap_flag,
    parse_sap_amount,
    strip_leading_zeros,
)


def _apply(spark, func, raw):
    """Run one parser on one raw value and return the Python result."""
    df = spark.createDataFrame([(raw,)], "raw string")
    return df.select(func(F.col("raw")).alias("v")).first()["v"]


# ---------------- parse_sap_date ----------------
@pytest.mark.parametrize("raw, expected", [
    ("20260901", date(2026, 9, 1)),       # normal SAP date
    ("00000000", None),                   # SAP's "no date"
    ("", None),                           # empty
    ("   ", None),                        # only spaces
    (None, None),                         # null
    ("20261345", None),                   # impossible date: null, not a crash
    (" 20260901 ", date(2026, 9, 1)),     # spaces around a valid date
])
def test_parse_sap_date(spark, raw, expected):
    assert _apply(spark, parse_sap_date, raw) == expected


# ---------------- parse_timestamp ----------------
@pytest.mark.parametrize("raw, expected", [
    ("2026-10-14 15:41:56", datetime(2026, 10, 14, 15, 41, 56)),    # time of day kept
    ("0000-00-00 00:00:00", None),                                  # all-zero = empty
    ("", None),
    (None, None),
    ("2026-13-40 99:99:99", None),                                  # invalid: null, not a crash
    (" 2026-10-14 15:41:56 ", datetime(2026, 10, 14, 15, 41, 56)),  # spaces around
])
def test_parse_timestamp(spark, raw, expected):
    assert _apply(spark, parse_timestamp, raw) == expected


# ---------------- parse_sap_inverted_date (TCURR.GDATU) ----------------
@pytest.mark.parametrize("raw, expected", [
    ("79739898", date(2026, 1, 1)),       # 99999999 - 79739898 = 20260101
    ("79739798", date(2026, 2, 1)),       # newer date = smaller number
    ("", None),
    (None, None),
    ("abc", None),                        # not a number: null, not a crash
])
def test_parse_sap_inverted_date(spark, raw, expected):
    assert _apply(spark, parse_sap_inverted_date, raw) == expected


# ---------------- parse_sap_flag ----------------
@pytest.mark.parametrize("raw, expected", [
    ("X", True),        # SAP true
    ("", False),        # blank = no
    (" ", False),       # only a space
    (None, False),      # null = no
    ("x", True),        # lowercase treated as true (decision)
    (" X ", True),      # spaces around
    ("Y", False),       # anything else = no
])
def test_parse_sap_flag(spark, raw, expected):
    assert _apply(spark, parse_sap_flag, raw) == expected


# ---------------- parse_sap_amount ----------------
@pytest.mark.parametrize("raw, expected", [
    ("14.000", Decimal("14.000")),        # quantity
    ("5752.89", Decimal("5752.89")),      # price
    ("150.00-", Decimal("-150.00")),      # SAP trailing minus
    ("-150.00", Decimal("-150.00")),      # normal minus still works
    (" 42 ", Decimal("42")),              # spaces around
    ("", None),                           # blank
    (None, None),                         # null
    ("abc", None),                        # not a number: null, not a crash
])
def test_parse_sap_amount(spark, raw, expected):
    assert _apply(spark, parse_sap_amount, raw) == expected


# ---------------- strip_leading_zeros ----------------
@pytest.mark.parametrize("raw, expected", [
    ("000000000050000110", "50000110"),   # SAP material number
    ("0000100833", "100833"),             # SAP vendor number
    ("0000", "0"),                        # all zeros: one stays
    ("0", "0"),                           # single zero
    ("ABC123", "ABC123"),                 # no leading zeros
    ("100", "100"),                       # zeros inside or at the end stay
    (None, None),                         # null
])
def test_strip_leading_zeros(spark, raw, expected):
    assert _apply(spark, strip_leading_zeros, raw) == expected