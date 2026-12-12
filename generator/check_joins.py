"""
Check that the generated SAP tables join the way the Data Guide says.
Run on a FULL snapshot date (e.g. the Dec 1 initial load):

    python -m generator.check_joins --snapshot-date 2026-12-01

Delta days are not checked on their own: a delta EKBE row can belong to a PO
created weeks earlier, so it only joins to EKKO/EKPO once all days are combined.

Result per join:
  OK        every key found
  EXPECTED  misses are the deliberate dirt (orphan vendor/material, blank vendor)
  FAIL      something is wrong with the generated data
"""
import argparse
import glob

import pandas as pd

try:
    from resources.dev.config import sap_landing_path as LANDING
except ImportError:
    LANDING = "./landing/sap"

ORPHAN_VENDOR, ORPHAN_MATERIAL = "0000999999", "000000000099999999"

ap = argparse.ArgumentParser()
ap.add_argument("--snapshot-date", required=True)
ap.add_argument("--landing", default=LANDING)
a = ap.parse_args()


def read(table):
    files = glob.glob(f"{a.landing}/{table}/dt={a.snapshot_date}/part-*.csv")
    if not files:
        raise FileNotFoundError(f"{table}: no part files for {a.snapshot_date}")
    return pd.concat((pd.read_csv(f, dtype=str, keep_default_na=False) for f in files), ignore_index=True)


T = {t: read(t) for t in ["t001", "t001k", "t001w", "t024", "mara", "makt", "marc", "mbew", "lfa1", "lfm1",
                          "lfbk", "cdhdr", "cdpos", "tcurr", "ekko", "ekpo", "eket", "eban", "ekbe"]}
results = []


def check(name, child, ckeys, parent, pkeys, allowed=None):
    """Count child rows whose key is missing in parent. `allowed` = mask of child rows that may miss."""
    left = child[ckeys].copy()
    left.columns = pkeys
    right = parent[pkeys].drop_duplicates()
    m = left.merge(right, on=pkeys, how="left", indicator=True)["_merge"].eq("left_only").to_numpy()
    total = int(m.sum())
    unexpected = int((m & ~allowed.to_numpy()).sum()) if allowed is not None else total
    status = "OK" if total == 0 else ("EXPECTED" if unexpected == 0 else "FAIL")
    results.append((status, name, len(child), total, unexpected))


ekko, ekpo, eket, eban, ekbe = (T[t] for t in ["ekko", "ekpo", "eket", "eban", "ekbe"])
bad_vendor = ekko.LIFNR.isin(["", ORPHAN_VENDOR])
bad_mat = ekpo.MATNR.eq(ORPHAN_MATERIAL)
ekpo_pr = ekpo[ekpo.BANFN != ""]
eban_conv = eban[eban.EBELN != ""]

# transactions
check("EKPO -> EKKO (EBELN)", ekpo, ["EBELN"], ekko, ["EBELN"])
check("EKKO -> EKPO (header has items)", ekko, ["EBELN"], ekpo, ["EBELN"])
check("EKPO -> EBAN (BANFN+BNFPO)", ekpo_pr, ["BANFN", "BNFPO"], eban, ["BANFN", "BNFPO"])
check("EBAN converted -> EKPO (EBELN+EBELP)", eban_conv, ["EBELN", "EBELP"], ekpo, ["EBELN", "EBELP"])
check("EKET -> EKPO", eket, ["EBELN", "EBELP"], ekpo, ["EBELN", "EBELP"])
check("EKPO -> EKET (every item has a promise)", ekpo, ["EBELN", "EBELP"], eket, ["EBELN", "EBELP"])
check("EKBE -> EKPO", ekbe, ["EBELN", "EBELP"], ekpo, ["EBELN", "EBELP"])

# vendor
check("EKKO -> LFA1 (LIFNR)", ekko, ["LIFNR"], T["lfa1"], ["LIFNR"], allowed=bad_vendor)
check("EKKO -> LFM1 (LIFNR+EKORG)", ekko, ["LIFNR", "EKORG"], T["lfm1"], ["LIFNR", "EKORG"], allowed=bad_vendor)
check("LFBK -> LFA1", T["lfbk"], ["LIFNR"], T["lfa1"], ["LIFNR"])
check("CDHDR -> LFA1 (OBJECTID)", T["cdhdr"], ["OBJECTID"], T["lfa1"], ["LIFNR"])
check("CDPOS -> CDHDR (CHANGENR)", T["cdpos"], ["CHANGENR"], T["cdhdr"], ["CHANGENR"])

# material and plant
check("EKPO -> MARA (MATNR)", ekpo, ["MATNR"], T["mara"], ["MATNR"], allowed=bad_mat)
check("MAKT -> MARA", T["makt"], ["MATNR"], T["mara"], ["MATNR"])
check("EKPO -> MARC (MATNR+WERKS)", ekpo, ["MATNR", "WERKS"], T["marc"], ["MATNR", "WERKS"], allowed=bad_mat)
check("EKPO -> MBEW (MATNR+BWKEY)", ekpo, ["MATNR", "WERKS"], T["mbew"], ["MATNR", "BWKEY"], allowed=bad_mat)
check("EKPO -> T001W (WERKS)", ekpo, ["WERKS"], T["t001w"], ["WERKS"])
check("T001W -> T001K (BWKEY)", T["t001w"], ["BWKEY"], T["t001k"], ["BWKEY"])
check("T001K -> T001 (BUKRS)", T["t001k"], ["BUKRS"], T["t001"], ["BUKRS"])

# purchasing group = department
check("EKKO -> T024 (EKGRP)", ekko, ["EKGRP"], T["t024"], ["EKGRP"])
check("EBAN -> T024 (EKGRP)", eban, ["EKGRP"], T["t024"], ["EKGRP"])
check("MARC -> T024 (EKGRP)", T["marc"][T["marc"].EKGRP != ""], ["EKGRP"], T["t024"], ["EKGRP"])

# currency: every foreign-currency PO needs a TCURR rate on or before its order date
tc = T["tcurr"].assign(valid_from=(99999999 - T["tcurr"].GDATU.astype(int)).astype(str))
fx = ekko[(ekko.WAERS != "INR") & (ekko.BEDAT != "00000000")]
first_rate = tc.groupby("FCURR").valid_from.min()
no_rate = fx.WAERS.map(first_rate).isna() | (fx.BEDAT < fx.WAERS.map(first_rate).fillna("99999999"))
results.append(("OK" if no_rate.sum() == 0 else "FAIL", "EKKO foreign WAERS -> TCURR rate", len(fx),
                int(no_rate.sum()), int(no_rate.sum())))

print(f"\nJoin check for {a.snapshot_date}  ({a.landing})\n")
print(f"{'status':<9} {'join':<42} {'rows':>9} {'missing':>8} {'unexpected':>10}")
for s, n, rows, miss, unexp in results:
    print(f"{s:<9} {n:<42} {rows:>9,} {miss:>8,} {unexp:>10,}")
fails = [r for r in results if r[0] == "FAIL"]
print(f"\n{len(results)} joins checked, {len(fails)} FAIL")