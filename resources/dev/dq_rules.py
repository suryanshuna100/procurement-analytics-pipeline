"""Data quality rules, run against the CURRENT silver tables after the silver load.

Each rule is one dict:
  rule_id        unique name, UPPER_CASE: <TABLE>_<WHAT>_<PROBLEM>
  table          silver table to check (a key of SAP_TABLES)
  type           "row"    -> a condition on one table; matching rows FAIL
                 "orphan" -> foreign key with no parent row (left_anti join)
                 "ratio"  -> quarantined rows / bronze rows for that date
  condition      (row only) Spark SQL text describing a BAD row
  fk, parent, pk (orphan only) child key columns, parent table, parent key columns (same order)
  severity       "warn" -> reported only;  "error" -> the DQ run raises at the end
  threshold_pct  allowed failure %; above it the rule is WARN (warn) or FAIL (error)
  description    plain English, shown in reports

Expected results on 2026-12-07 are noted next to each rule.
"""
from resources.dev.config import SAP_TABLES

DQ_RULES = [
    # ---------------- Vendor on PO header ----------------
    {
        "rule_id": "EKKO_VENDOR_MISSING",
        "table": "ekko", "type": "row",
        "condition": "vendor_id IS NULL OR trim(vendor_id) = ''",
        "severity": "warn", "threshold_pct": 1.0,
        "description": "PO header has no vendor",                          # 261
    },
    {
        "rule_id": "EKKO_VENDOR_ORPHAN",
        "table": "ekko", "type": "orphan",
        "fk": ["vendor_id"], "parent": "lfa1", "pk": ["vendor_id"],
        "severity": "warn", "threshold_pct": 1.0,
        "description": "PO vendor not found in vendor master (LFA1)",      # 273
    },
    # ---------------- PO header values ----------------
    {
        "rule_id": "EKKO_PO_DATE_MISSING",
        "table": "ekko", "type": "row",
        "condition": "po_date IS NULL",
        "severity": "warn", "threshold_pct": 1.0,
        "description": "PO header has no PO date (BEDAT was 00000000)",
    },
    # ---------------- PO items ----------------
    {
        "rule_id": "EKPO_PO_ORPHAN",
        "table": "ekpo", "type": "orphan",
        "fk": ["po_number"], "parent": "ekko", "pk": ["po_number"],
        "severity": "error", "threshold_pct": 0.0,
        "description": "PO item has no PO header - pipeline problem, not source dirt",  # 0
    },
    {
        "rule_id": "EKPO_MATERIAL_ORPHAN",
        "table": "ekpo", "type": "orphan",
        "fk": ["material_id"], "parent": "mara", "pk": ["material_id"],
        "severity": "warn", "threshold_pct": 1.0,
        "description": "PO item material not found in material master (MARA)",          # 964
    },
    {
        "rule_id": "EKPO_NEGATIVE_PRICE",
        "table": "ekpo", "type": "row",
        "condition": "net_price < 0",
        "severity": "warn", "threshold_pct": 0.5,
        "description": "PO item has a negative net price",                 # 1,001
    },
    # ---------------- Purchase requisitions ----------------
    {
        "rule_id": "EBAN_ZERO_QTY",
        "table": "eban", "type": "row",
        "condition": "requested_quantity = 0",
        "severity": "warn", "threshold_pct": 1.0,
        "description": "Purchase requisition with quantity 0",             # 869
    },
]   # <- the list of hand-written rules ends here

# ---------------- Quarantine share per table (generated: one rule per SAP table) ----------------
DQ_RULES += [
    {
        "rule_id": f"{table.upper()}_QUARANTINE_HIGH",
        "table": table, "type": "ratio",
        "severity": "error", "threshold_pct": 1.0,
        "description": "More than 1% of today's bronze rows were quarantined",
    }
    for table in SAP_TABLES
]

# ---------------- Self-check: a config typo fails on import ----------------
_ids = [r["rule_id"] for r in DQ_RULES]
assert len(_ids) == len(set(_ids)), "duplicate rule_id in DQ_RULES"
for _r in DQ_RULES:
    assert _r["type"] in ("row", "orphan", "ratio"), f"{_r['rule_id']}: unknown type {_r['type']}"
    assert _r["severity"] in ("warn", "error"), f"{_r['rule_id']}: bad severity {_r['severity']}"