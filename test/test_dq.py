import pytest

from src.dq.dq_checks import decide_status, find_orphans, sample_keys


@pytest.mark.parametrize("pct, threshold, severity, expected", [
    (0.29, 1.0, "warn",  "PASS"),    # below the limit
    (1.0,  1.0, "warn",  "PASS"),    # exactly at the limit still passes (<=)
    (1.5,  1.0, "warn",  "WARN"),    # above, warn rule
    (1.5,  1.0, "error", "FAIL"),    # above, error rule
    (0.0,  0.0, "error", "PASS"),    # zero-tolerance rule with no failures
    (0.01, 0.0, "error", "FAIL"),    # zero-tolerance rule with one failure
])
def test_decide_status(pct, threshold, severity, expected):
    assert decide_status(pct, threshold, severity) == expected


def test_orphans_ignore_null_and_blank_keys(spark):
    child = spark.createDataFrame(
        [("PO1", "V1"), ("PO2", "V9"), ("PO3", None), ("PO4", " ")],
        "po_number string, vendor_id string")
    parent = spark.createDataFrame([("V1",), ("V2",)], "vendor_id string")

    checked, orphans = find_orphans(child, parent, ["vendor_id"], ["vendor_id"])

    assert checked.count() == 2                                       # PO3, PO4 have no key
    assert [r["po_number"] for r in orphans.collect()] == ["PO2"]    # only the real orphan


def test_orphans_with_different_column_names_and_two_keys(spark):
    child = spark.createDataFrame(
        [("M1", "P1"), ("M1", "P2"), ("M2", "P1")],
        "material_id string, plant_id string")
    parent = spark.createDataFrame([("M1", "P1"), ("M2", "P1")], "matnr string, werks string")

    _, orphans = find_orphans(child, parent, ["material_id", "plant_id"], ["matnr", "werks"])

    assert [(r["material_id"], r["plant_id"]) for r in orphans.collect()] == [("M1", "P2")]


def test_sample_keys_joins_composite_keys(spark):
    failed = spark.createDataFrame([("4500000001", "00010")], "po_number string, po_item string")
    assert sample_keys(failed, ["po_number", "po_item"]) == "4500000001/00010"
    