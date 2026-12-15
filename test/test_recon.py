from pyspark.sql import functions as F

from src.recon.recon_checks import distinct_keys, result


def test_result_match():
    r = result("r", "2026-12-07", "ekpo", "X", 100, 100)
    assert (r["status"], r["diff"]) == ("MATCH", 0)


def test_result_mismatch_shows_signed_diff():
    r = result("r", "2026-12-07", "ekpo", "X", 100, 97)
    assert (r["status"], r["diff"]) == ("MISMATCH", -3)       # 3 rows lost


def test_result_missing_when_a_side_is_unknown():
    assert result("r", "2026-12-07", "ekpo", "X", None, 5)["status"] == "MISSING"
    assert result("r", "2026-12-07", "ekpo", "X", 5, None)["status"] == "MISSING"


def test_distinct_keys_trims_like_silver(spark):
    df = spark.createDataFrame([("4500000001",), (" 4500000001 ",), ("4500000002",)], "ebeln string")
    assert distinct_keys(df, "ekko") == 2        # EKKO key = EBELN; spaces do not make a new key