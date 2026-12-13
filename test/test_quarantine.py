from src.silver.quarantine import split_quarantine

SPEC = [
    ("ebeln", "po_number", "string"),
    ("aedat", "item_changed_date", "date"),
    ("netpr", "net_price", "money"),
]
SCHEMA = "ebeln string, aedat string, netpr string, snapshot_date string, run_id string"


def test_split_quarantine(spark):
    rows = [
        ("4500000001", "20260901", "10.00", "2026-12-01", "r1"),   # good
        ("4500000002", "00000000", "",      "2026-12-01", "r1"),   # good: SAP empty date, blank price
        (None,         "20260901", "10.00", "2026-12-01", "r1"),   # missing key
        ("4500000004", "2026XX01", "10.00", "2026-12-01", "r1"),   # bad date
        ("",           "2026XX01", "abc",   "2026-12-01", "r1"),   # three problems at once
    ]
    df = spark.createDataFrame(rows, SCHEMA)

    good, quarantine = split_quarantine(df, "ekpo", SPEC, ["ebeln"])

    assert good.count() == 2
    assert quarantine.count() == 3
    assert good.count() + quarantine.count() == df.count()      # nothing lost

    reasons = {r["reject_reason"] for r in quarantine.collect()}
    assert "missing key: ebeln" in reasons
    assert "cannot parse aedat as date: '2026XX01'" in reasons
    assert ("missing key: ebeln; cannot parse aedat as date: '2026XX01'; "
            "cannot parse netpr as money: 'abc'") in reasons


def test_quarantine_keeps_raw_record(spark):
    df = spark.createDataFrame([(None, "2026XX01", "10.00", "2026-12-01", "r1")], SCHEMA)

    _, quarantine = split_quarantine(df, "ekpo", SPEC, ["ebeln"])
    row = quarantine.first()

    assert row["table_name"] == "ekpo"
    assert '"aedat":"2026XX01"' in row["raw_record"]            # original value kept for reprocessing