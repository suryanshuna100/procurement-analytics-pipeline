from src.silver.dedup import deduplicate, silver_key_columns

SCHEMA = "po_number string, po_item string, changed_at string, net_price string, source_file string"


def test_deduplicate_keeps_latest_and_one_copy(spark):
    rows = [
        ("4500000025", "00020", "2026-12-03 15:41:00", "120.00", "f1"),   # latest version → keep
        ("4500000025", "00020", "2026-12-03 09:10:00", "100.00", "f1"),   # older version
        ("4500000025", "00020", "2026-12-03 09:10:00", "100.00", "f2"),   # exact copy of the older one
        ("4500000031", "00010", "2026-12-03 11:00:00", "50.00",  "f1"),   # different key → keep
        ("4500000031", "00010", "2026-12-03 11:00:00", "50.00",  "f2"),   # exact copy → drop one
    ]
    df = spark.createDataFrame(rows, SCHEMA)

    result = {(r["po_number"], r["po_item"]): r["net_price"]
              for r in deduplicate(df, ["po_number", "po_item"]).collect()}

    assert len(result) == 2                                   # one row per key
    assert result[("4500000025", "00020")] == "120.00"        # the latest version won


def test_silver_key_columns():
    spec = [("ebeln", "po_number", "string"), ("ebelp", "po_item", "string")]
    assert silver_key_columns(spec, ["ebeln", "ebelp"]) == ["po_number", "po_item"]