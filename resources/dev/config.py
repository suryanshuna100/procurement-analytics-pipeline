from datetime import date

# ---------------- paths ----------------
DATA_ROOT = "D:/data"                              # forward slashes work for Python and Spark on Windows

sap_landing_path = f"{DATA_ROOT}/landing/sap"      # BOTH generators write here (must be one folder)
bronze_path      = f"{DATA_ROOT}/bronze"
silver_path      = f"{DATA_ROOT}/silver"
gold_path        = f"{DATA_ROOT}/gold"
ops_path         = f"{DATA_ROOT}/ops"              # run_log, DQ results, quarantine
checkpoint_path  = f"{DATA_ROOT}/checkpoints"
dq_results_path = f"{ops_path}/dq_results"
recon_results_path = f"{ops_path}/recon_results"



bronze_root      = f"{bronze_path}/sap"            # one Delta table per SAP table: bronze/sap/<table>
silver_root = f"{silver_path}/sap"            # one Delta table per SAP table: silver/sap/<table>
quarantine_path = f"{ops_path}/quarantine"

processing_date = date.today().strftime("%Y-%m-%d")

# ---------------- SAP tables ----------------
# load_type describes what each daily landing file contains (decided by profiling
# notebooks/01_profile_sap_landing.ipynb on 7 days of data, 2026-12-01 to 2026-12-07):
#   full        - the whole table every day          -> silver takes the latest snapshot
#   incremental - only rows created/changed that day -> silver MERGEs on keys (upsert)
#   append      - only new rows, never re-sent       -> silver inserts keys not yet present
# Bronze treats all three the same: each day's file becomes one snapshot_date partition.
#
# Evidence notation:  rows/day | days_present {days: number_of_keys}

SAP_TABLES = {
    # ---------------- Org structure ----------------
    "t001": {
        "keys": ["BUKRS"],
        "load_type": "full",  # 3 rows every day | {7: 3}, all keys on all days
        "columns": ["BUKRS", "BUTXT", "LAND1", "WAERS"],
    },
    "t001k": {
        "keys": ["BWKEY"],
        "load_type": "full",  # 12 rows every day | {7: 12}
        "columns": ["BWKEY", "BUKRS"],
    },
    "t001w": {
        "keys": ["WERKS"],
        "load_type": "full",  # 12 rows every day | {7: 12}
        "columns": ["WERKS", "NAME1", "BWKEY", "EKORG", "STRAS", "PSTLZ", "ORT01", "REGIO",
                    "LAND1", "FABKL", "ZZ_PLANT_CATEGORY", "ZZ_GSTIN", "ZZ_ACTIVE"],
    },
    "t024": {
        "keys": ["EKGRP"],
        "load_type": "full",  # 8 rows every day | {7: 8}
        "columns": ["EKGRP", "EKNAM", "EKTEL", "ZZ_BUYER_NAME"],
    },
    "tcurr": {
        "keys": ["KURST", "FCURR", "TCURR", "GDATU"],
        "load_type": "full",  # 60 rows every day | {7: 60}; has CHANGED_ON but file is still a full snapshot
        "columns": ["KURST", "FCURR", "TCURR", "GDATU", "UKURS", "FFACT", "TFACT", "CHANGED_ON"],
    },

    # ---------------- Material ----------------
    "mara": {
        "keys": ["MATNR"],
        "load_type": "full",  # 500 rows every day | {7: 500}; has CHANGED_ON but full snapshot
        "columns": ["MATNR", "ERSDA", "ERNAM", "LAEDA", "LVORM", "MTART", "MBRSH", "MATKL",
                    "BISMT", "MEINS", "BSTME", "BRGEW", "NTGEW", "GEWEI", "MFRPN",
                    "ZZ_HSN_CODE", "ZZ_HAZARDOUS", "XCHPF", "CHANGED_ON"],
    },
    "makt": {
        "keys": ["MATNR", "SPRAS"],
        "load_type": "full",  # 500 rows every day | {7: 500}
        "columns": ["MATNR", "SPRAS", "MAKTX"],
    },
    "marc": {
        "keys": ["MATNR", "WERKS"],
        "load_type": "full",  # 1,135 rows every day | {7: 1135}
        "columns": ["MATNR", "WERKS", "BESKZ", "SOBSL", "DISMM", "DISPO", "EKGRP", "PLIFZ",
                    "WEBAZ", "MINBE", "EISBE", "BSTMI", "MAABC", "KORDB", "LVORM"],
    },
    "mbew": {
        "keys": ["MATNR", "BWKEY", "BWTAR"],  # BWTAR may be empty -> null-safe join (<=>) in silver
        "load_type": "full",  # 1,135 rows every day | {7: 1135}
        "columns": ["MATNR", "BWKEY", "BWTAR", "BKLAS", "VPRSV", "STPRS", "VERPR", "PEINH"],
        "optional_keys": ["BWTAR"], #empty unless split valuation
    },

    # ---------------- Vendor ----------------
    # SCD2 vendor dimension = LFA1 + LFM1 + LFBK joined; expect 202 rows after this week
    # (200 current + 2 history). Source dates agree with CDPOS, times do not -> day-level history.
    "lfa1": {
        "keys": ["LIFNR"],
        "load_type": "full",  # 200 rows every day | {7: 200}; 201 distinct versions:
                              # 0000101085 ZZ_PREFERRED X -> empty on 2026-12-05 (matches CDPOS 4000000275)
        "columns": ["LIFNR", "LAND1", "NAME1", "ORT01", "PSTLZ", "REGIO", "STRAS", "STCD3",
                    "KTOKK", "ERDAT", "ERNAM", "SPERM", "SPERR", "LOEVM", "ZZ_CATEGORY",
                    "ZZ_RISK_RATING", "ZZ_MSME", "ZZ_MSME_CAT", "ZZ_PREFERRED",
                    "ZZ_SUPPLIED_MATKL", "CHANGED_ON"],
    },
    "lfm1": {
        "keys": ["LIFNR", "EKORG"],
        "load_type": "full",  # 200 rows every day | {7: 200};
                              # 0000100833 INCO1 DAP -> FCA on 2026-12-06 (matches CDPOS 4000000221)
        "columns": ["LIFNR", "EKORG", "WAERS", "ZTERM", "INCO1", "ERDAT", "CHANGED_ON"],
    },
    "lfbk": {
        "keys": ["LIFNR", "BANKS", "BANKL", "BANKN"],
        "load_type": "full",  # 200 rows every day | {7: 200}
        "columns": ["LIFNR", "BANKS", "BANKL", "BANKN", "ZZ_BANK_NAME", "CHANGED_ON"],
    },

    # ---------------- Change documents ----------------
    "cdhdr": {
        "keys": ["OBJECTCLAS", "OBJECTID", "CHANGENR"],
        "load_type": "full",  # cumulative snapshot that grows: 340 rows Dec 1-4, 341 Dec 5, 342 Dec 6-7
                              # | {7: 340, 3: 1, 2: 1}; old rows never dropped, so not append
        "columns": ["CHANGENR", "OBJECTCLAS", "OBJECTID", "USERNAME", "UDATE", "UTIME",
                    "TCODE", "CHANGED_ON"],
    },
    "cdpos": {
        # TABKEY not in source (real SAP has it); key without it was unique on all 7 days
        "keys": ["OBJECTCLAS", "OBJECTID", "CHANGENR", "TABNAME", "FNAME", "CHNGIND"],
        "load_type": "full",  # cumulative snapshot: 496 rows Dec 1-4, 497 Dec 5, 498 Dec 6-7
                              # | {7: 496, 3: 1, 2: 1}
        "columns": ["CHANGENR", "OBJECTCLAS", "OBJECTID", "TABNAME", "FNAME", "CHNGIND",
                    "VALUE_OLD", "VALUE_NEW", "CHANGED_ON"],
    },

    # ---------------- Purchasing ----------------
    # Pattern: large initial load on 2026-12-01, then small daily deltas.
    "eban": {
        "keys": ["BANFN", "BNFPO"],
        "load_type": "incremental",  # 255,629 initial, then ~4,800/day | {1: 255977, 2: 14391}
                                     # 14,391 items re-sent after a change (e.g. converted to PO)
        "columns": ["BANFN", "BNFPO", "BSART", "BSTYP", "LOEKZ", "STATU", "EKGRP", "AFNAM",
                    "TXZ01", "MATNR", "WERKS", "LGORT", "MATKL", "MENGE", "MEINS", "BADAT",
                    "LFDAT", "PREIS", "PEINH", "WAERS", "FRGKZ", "EBELN", "EBELP", "BEDAT",
                    "CHANGED_ON"],
    },
    "ekko": {
        "keys": ["EBELN"],
        "load_type": "incremental",  # 88,289 initial, then ~960/day | {1: 94046}
                                     # never re-sent in this data, but real PO headers do change;
                                     # upsert handles both, insert-only would miss future changes
        "columns": ["EBELN", "BUKRS", "BSTYP", "BSART", "LOEKZ", "AEDAT", "ERNAM", "LIFNR",
                    "ZTERM", "EKORG", "EKGRP", "WAERS", "WKURS", "BEDAT", "INCO1", "CHANGED_ON"],
    },
    "ekpo": {
        "keys": ["EBELN", "EBELP"],
        "load_type": "incremental",  # 310,345 initial, then ~8,800/day | {1: 297521, 2: 30610, 3: 864}
                                     # DQ: 1,769 exact duplicate rows (1,507 on Dec 1) -> dropDuplicates in silver
        "columns": ["EBELN", "EBELP", "LOEKZ", "AEDAT", "TXZ01", "MATNR", "WERKS", "LGORT",
                    "MATKL", "MENGE", "MEINS", "NETPR", "PEINH", "NETWR", "KNTTP", "PSTYP",
                    "WEPOS", "WEBRE", "ELIKZ", "EREKZ", "BANFN", "BNFPO", "CHANGED_ON"],
    },
    "eket": {
        "keys": ["EBELN", "EBELP", "ETENR"],
        "load_type": "incremental",  # 308,838 initial, then ~7,100/day | {1: 306798, 2: 22055, 3: 142}
                                     # re-sent as goods arrive (WEMNG grows)
        "columns": ["EBELN", "EBELP", "ETENR", "EINDT", "SLFDT", "MENGE", "WEMNG", "CHANGED_ON"],
    },
    "ekbe": {
        "keys": ["EBELN", "EBELP", "ZEKKN", "VGABE", "GJAHR", "BELNR", "BUZEI"],
        "load_type": "append",  # 388,714 initial, then ~7,400/day | {1: 433257}
                                # PO history documents never change; a reversal is a new document
        "columns": ["EBELN", "EBELP", "ZEKKN", "VGABE", "GJAHR", "BELNR", "BUZEI", "BEWTP",
                    "BWART", "BUDAT", "MENGE", "DMBTR", "WRBTR", "WAERS", "SHKZG", "CPUDT",
                    "CHANGED_ON"],
    },
}