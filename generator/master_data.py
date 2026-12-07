"""
Synthetic SAP P2P master data, written as SAP tables as of a snapshot date.

Run once per snapshot date, BEFORE generate_po_tables.py:
    python generate_master_data.py --snapshot-date 2026-12-05

Outputs one folder per table:  <landing>/<table>/dt=YYYY-MM-DD/part-00000.csv + _SUCCESS

  t001      company codes                      full load
  t001k     valuation area -> company code     full load
  t001w     plants                             full load
  t024      purchasing groups (one per dept)   full load
  mara      material master (general)          incremental on CHANGED_ON (LAEDA)
  makt      material descriptions              full load
  marc      material plant data                full load
  mbew      material valuation (prices)        full load
  lfa1      vendor general data (as of date)   incremental on CHANGED_ON
  lfm1      vendor purchasing data (as of)     incremental on CHANGED_ON
  lfbk      vendor bank details (as of)        incremental on CHANGED_ON
  cdhdr     change document headers (vendor)   incremental on CHANGED_ON
  cdpos     change document items (vendor)     incremental on CHANGED_ON
  tcurr     exchange rates (GDATU inverted!)   incremental on CHANGED_ON

Plus <landing>/_sim_support/po_candidates/ and /departments/ : NOT SAP tables. It tells the PO
generator which vendor can sell which material at which plant. It does not
depend on the snapshot date, so purchase orders never change between runs.

Formats are raw SAP: dates YYYYMMDD, flags 'X' or '', IDs with leading zeros
(LIFNR 10 chars, MATNR 18 chars). CHANGED_ON is a technical column standing in
for what SAP change capture (ODP / SLT) would give you in a real project.

Deterministic: every random draw happens for the full history (up to
HISTORY_END) regardless of the snapshot date; the snapshot only filters.
"""
import argparse
import hashlib
import random
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd

try:
    from resources.dev.config import sap_landing_path as LANDING
except ImportError:
    LANDING = "./landing/sap"
    print(f"WARNING: resources.dev.config not found -> writing to {Path(LANDING).resolve()}")

SEED = 42
N_VENDORS = 200
N_MATERIALS = 500
HISTORY_START = date(2022, 1, 1)
HISTORY_END = date(2027, 1, 31)      # vendor / material changes keep happening during your daily runs
SIM_START = date(2026, 9, 1)         # must match generate_po_tables.py

parser = argparse.ArgumentParser()
parser.add_argument("--snapshot-date", required=True,
                    type=lambda s: datetime.strptime(s, "%Y-%m-%d").date())
parser.add_argument("--out", default=LANDING)
args = parser.parse_args()
SNAP = args.snapshot_date
OUT = Path(args.out)
if SNAP < SIM_START:
    raise ValueError(f"snapshot {SNAP} is before SIM_START {SIM_START}")

rng = random.Random(SEED)


def rand_date(a: date, b: date) -> date:
    return a + timedelta(days=rng.randint(0, (b - a).days))


def d8(d):
    return "" if d is None else d.strftime("%Y%m%d")


def x(flag):
    return "X" if flag else ""


def stable_int(*parts, mod=10**9):
    h = hashlib.md5("|".join(map(str, parts)).encode()).hexdigest()
    return int(h, 16) % mod


def ts(d, *salt):
    """Deterministic time of day for a change on date d."""
    secs = 8 * 3600 + stable_int(d, *salt, mod=11 * 3600)
    return (datetime.combine(d, datetime.min.time()) + timedelta(seconds=secs)).strftime("%Y-%m-%d %H:%M:%S")


def write(df: pd.DataFrame, table: str, folder: Path = None):
    path = (folder or OUT / table) / f"dt={SNAP.isoformat()}"
    path.mkdir(parents=True, exist_ok=True)
    df.to_csv(path / "part-00000.csv", index=False)
    (path / "_SUCCESS").touch()
    print(f"{table:<14} {len(df):>7} rows -> {path}")


# --------------------------------------------------------------------------- #
# Reference data
# --------------------------------------------------------------------------- #
CITIES_IN = [
    ("Pune", "MH", "411001"), ("Mumbai", "MH", "400001"), ("Chennai", "TN", "600001"),
    ("Bengaluru", "KA", "560001"), ("Hyderabad", "TG", "500001"), ("Ahmedabad", "GJ", "380001"),
    ("Gurugram", "HR", "122001"), ("Noida", "UP", "201301"), ("Kolkata", "WB", "700001"),
    ("Coimbatore", "TN", "641001"), ("Vadodara", "GJ", "390001"), ("Nashik", "MH", "422001"),
    ("Ludhiana", "PB", "141001"), ("Jamshedpur", "JH", "831001"), ("Rajkot", "GJ", "360001"),
]
STATE_GST_CODE = {"MH": "27", "TN": "33", "KA": "29", "TG": "36", "GJ": "24", "HR": "06",
                  "UP": "09", "WB": "19", "PB": "03", "JH": "20"}
FOREIGN = [
    ("DE", "Stuttgart", "BW", "70173", "EUR"), ("DE", "Munich", "BY", "80331", "EUR"),
    ("CN", "Shenzhen", "GD", "518000", "CNY"), ("CN", "Suzhou", "JS", "215000", "CNY"),
    ("US", "Houston", "TX", "77002", "USD"), ("US", "Detroit", "MI", "48201", "USD"),
    ("JP", "Nagoya", "23", "450-0002", "JPY"), ("SG", "Singapore", "SG", "018989", "SGD"),
]
STREETS = ["Industrial Area Phase II", "MIDC Road", "GIDC Estate", "SIPCOT Park", "Ring Road",
           "Tech Park Main Rd", "Station Road", "Sector 63", "Hinjewadi Phase 1", "Peenya Stage 3"]
NAME_A = ["Shree", "Apex", "Vardhman", "Sigma", "Bharat", "Precision", "Universal", "Global",
          "Kaveri", "Sahyadri", "Orion", "Trident", "Allied", "Supreme", "National", "Indus",
          "Zenith", "Ganesh", "Nova", "Prime", "Metro", "Eastern", "Western", "Royal"]
NAME_B = ["Castings", "Polymers", "Steel", "Fasteners", "Electricals", "Packaging", "Chemicals",
          "Forgings", "Logistics", "Engineering", "Components", "Industrial Supplies", "Plastics",
          "Bearings", "Hydraulics", "IT Services", "Facility Services", "Lubricants"]
NAME_C = ["Pvt Ltd", "Ltd", "Industries", "LLP", "& Co"]
FOREIGN_NAMES = {"DE": ["GmbH", "AG"], "CN": ["Co., Ltd"], "US": ["Inc", "LLC"],
                 "JP": ["K.K."], "SG": ["Pte Ltd"]}
VENDOR_CATS = {
    "Raw Material": ["RM-STEEL", "RM-POLY", "RM-CHEM", "RM-ALUM"],
    "Components": ["CMP-ELEC", "CMP-MECH", "CMP-FAST", "CMP-BRG"],
    "Packaging": ["PKG-CORR", "PKG-PLAS"],
    "MRO": ["MRO-SPARE", "MRO-LUBE", "MRO-TOOL"],
    "Services": ["SRV-LOG", "SRV-IT", "SRV-FAC"],
}
PAYMENT_TERMS = ["Z030", "Z045", "Z060", "Z090", "Z015", "Z000"]
INCOTERMS = ["EXW", "FCA", "FOB", "CIF", "DAP", "DDP"]
RISK = ["Low", "Medium", "High"]
BANKS = ["HDFC Bank", "ICICI Bank", "State Bank of India", "Axis Bank", "Kotak Mahindra Bank"]
BANKS_FOREIGN = {"DE": ["Deutsche Bank", "Commerzbank"], "CN": ["Bank of China", "ICBC"],
                 "US": ["JPMorgan Chase", "Citibank"], "JP": ["MUFG Bank"], "SG": ["DBS Bank"]}
BUYERS = ["RSHARMA", "APATIL", "KIYER", "MREDDY", "SGUPTA", "NJOSHI", "DMEHTA"]
STORAGE_LOCS = ["0001", "0002", "RM01", "SP01"]

# --------------------------------------------------------------------------- #
# 1. Company codes, plants  (T001, T001K, T001W)
# --------------------------------------------------------------------------- #
PLANTS = [
    # WERKS, NAME1, BUKRS, city, region, pin, category, EKORG
    ("1000", "Pune Assembly Plant", "1000", "Pune", "MH", "411019", "Manufacturing", "1000"),
    ("1010", "Chakan Machining Plant", "1000", "Pune", "MH", "410501", "Manufacturing", "1000"),
    ("1100", "Chennai Body Shop", "1000", "Chennai", "TN", "602105", "Manufacturing", "1000"),
    ("1200", "Sanand Assembly Plant", "1000", "Ahmedabad", "GJ", "382170", "Manufacturing", "1000"),
    ("1300", "Hosur Components Plant", "1000", "Hosur", "TN", "635109", "Manufacturing", "1000"),
    ("1500", "Bhiwandi Central DC", "1000", "Bhiwandi", "MH", "421302", "Distribution Center", "1000"),
    ("1510", "Gurugram North DC", "1000", "Gurugram", "HR", "122413", "Distribution Center", "1000"),
    ("1520", "Kolkata East DC", "1000", "Kolkata", "WB", "711302", "Distribution Center", "1000"),
    ("1600", "Bengaluru R&D Center", "1000", "Bengaluru", "KA", "560100", "R&D", "1000"),
    ("2000", "Stuttgart Engineering", "2000", "Stuttgart", "BW", "70565", "R&D", "2000"),
    ("2100", "Suzhou Sourcing Hub", "2100", "Suzhou", "JS", "215021", "Warehouse", "2100"),
    ("1900", "Nashik Plant (closed)", "1000", "Nashik", "MH", "422010", "Manufacturing", "1000"),
]
T001 = [("1000", "Acme Mobility India Pvt Ltd", "IN", "INR"),
        ("2000", "Acme Mobility Europe GmbH", "DE", "EUR"),
        ("2100", "Acme Mobility (Suzhou) Co., Ltd", "CN", "CNY")]
CC = {b: (land, cur) for b, _, land, cur in T001}

t001 = pd.DataFrame(T001, columns=["BUKRS", "BUTXT", "LAND1", "WAERS"])
t001k = pd.DataFrame([(w, b) for w, _, b, *_ in PLANTS], columns=["BWKEY", "BUKRS"])
plant_rows = []
for w, name, bukrs, city, region, pin, cat, ekorg in PLANTS:
    land, _ = CC[bukrs]
    active = w != "1900"
    plant_rows.append({
        "WERKS": w, "NAME1": name, "BWKEY": w, "EKORG": ekorg,
        "STRAS": rng.choice(STREETS), "PSTLZ": pin, "ORT01": city, "REGIO": region, "LAND1": land,
        "FABKL": land,
        "ZZ_PLANT_CATEGORY": cat,
        "ZZ_GSTIN": (f"{STATE_GST_CODE[region]}AACCA{rng.randint(1000, 9999)}A1Z{rng.randint(1, 9)}"
                     if land == "IN" else ""),
        "ZZ_ACTIVE": x(active),
    })
t001w = pd.DataFrame(plant_rows)
active_plants = [p["WERKS"] for p in plant_rows
                 if p["ZZ_ACTIVE"] and p["ZZ_PLANT_CATEGORY"] in ("Manufacturing", "R&D", "Distribution Center")]
PO_PLANTS = {p["WERKS"] for p in plant_rows
             if p["ZZ_ACTIVE"] and p["LAND1"] == "IN" and p["ZZ_PLANT_CATEGORY"] in ("Manufacturing", "Distribution Center")}

# --------------------------------------------------------------------------- #
# 2. Material master  (MARA, MAKT, MARC, MBEW)
# --------------------------------------------------------------------------- #
MATGRP = {
    # MATKL: (desc, MTART, MEINS, direct/indirect, (min,max) price INR, nouns)
    "RM-STEEL": ("Steel sheets & bars", "ROH", "KG", "Direct", (60, 140),
                 ["CRCA Sheet 1.2mm", "HR Coil 3mm", "EN8 Round Bar 40mm", "SS304 Sheet 2mm", "GI Sheet 0.8mm"]),
    "RM-ALUM": ("Aluminium ingots & extrusions", "ROH", "KG", "Direct", (220, 320),
                ["Al Ingot ADC12", "Al Extrusion 6063", "Al Sheet 5052 1.5mm"]),
    "RM-POLY": ("Polymers & resins", "ROH", "KG", "Direct", (90, 260),
                ["PP Granules Black", "ABS Resin Natural", "PA66 GF30", "PC Resin Clear", "HDPE Granules"]),
    "RM-CHEM": ("Paints & chemicals", "ROH", "L", "Direct", (150, 900),
                ["Primer Grey", "Top Coat Red", "Phosphating Chemical", "Thinner", "Adhesive PU"]),
    "CMP-ELEC": ("Electrical & electronic parts", "HALB", "EA", "Direct", (40, 4500),
                 ["Wiring Harness Main", "ECU Assembly", "Relay 12V 40A", "Headlamp LED", "Sensor Speed", "Fuse Box"]),
    "CMP-MECH": ("Machined & mechanical parts", "HALB", "EA", "Direct", (120, 6000),
                 ["Brake Disc", "Gear Shaft", "Steering Knuckle", "Crankshaft", "Clutch Plate", "Wheel Hub"]),
    "CMP-FAST": ("Fasteners", "ROH", "EA", "Direct", (1, 25),
                 ["Hex Bolt M8x25", "Hex Nut M10", "Washer M8", "Rivet 4mm", "Self-tap Screw M5"]),
    "CMP-BRG": ("Bearings & seals", "ROH", "EA", "Direct", (80, 1500),
                ["Ball Bearing 6205", "Taper Roller Bearing", "Oil Seal 40x62", "O-Ring 25mm"]),
    "PKG-CORR": ("Corrugated packaging", "VERP", "EA", "Direct", (15, 180),
                 ["Carton 5-ply 600x400", "Carton 3-ply 300x200", "Partition Insert", "Pallet Wooden"]),
    "PKG-PLAS": ("Plastic packaging", "VERP", "EA", "Direct", (5, 90),
                 ["Stretch Film Roll", "PE Bag 300x400", "Bubble Wrap Roll", "VCI Bag"]),
    "MRO-SPARE": ("Machine spares", "ERSA", "EA", "Indirect", (300, 45000),
                  ["Servo Motor 2kW", "Proximity Switch", "Hydraulic Pump", "PLC Module", "Conveyor Belt"]),
    "MRO-LUBE": ("Lubricants & oils", "HIBE", "L", "Indirect", (180, 650),
                 ["Hydraulic Oil 68", "Cutting Oil", "Grease EP2", "Gear Oil 90"]),
    "MRO-TOOL": ("Tools & consumables", "HIBE", "EA", "Indirect", (50, 8000),
                 ["Carbide Insert", "Drill Bit 8mm", "Welding Wire 1.2mm", "Safety Gloves", "Grinding Wheel"]),
    "SRV-LOG": ("Logistics services", "DIEN", "AU", "Indirect", (5000, 90000),
                ["Inbound Freight FTL", "Customs Clearance", "Warehousing Service"]),
    "SRV-IT": ("IT services", "DIEN", "AU", "Indirect", (20000, 400000),
               ["SAP AMS Support", "Cloud Hosting", "Laptop Lease"]),
    "SRV-FAC": ("Facility services", "DIEN", "AU", "Indirect", (8000, 150000),
                ["Housekeeping", "Security Services", "Canteen Services"]),
}
WEIGHT_UOM = {"KG": 1.0, "L": 0.9}

# Purchasing groups (T024) = one buyer team per requesting DEPARTMENT.
# A PO belongs to the department that raised the need, whatever the material.
# (group, department, lead buyer, buyer user id, share of POs, requisitioners, material groups it buys)
DEPARTMENTS = [
    ("P01", "Production", "Ravi Sharma", "RSHARMA", 0.44, ["PKULKARNI", "SDESAI", "AJADHAV"],
     ["RM-STEEL", "RM-ALUM", "RM-POLY", "RM-CHEM", "CMP-ELEC", "CMP-MECH", "CMP-FAST", "CMP-BRG"]),
    ("P02", "Maintenance", "Mahesh Reddy", "MREDDY", 0.16, ["RNAIR", "VPAWAR"],
     ["MRO-SPARE", "MRO-LUBE", "MRO-TOOL", "CMP-BRG", "CMP-ELEC"]),
    ("P03", "Quality", "Anita Patil", "APATIL", 0.05, ["AKHAN", "MSHAH"], ["RM-CHEM", "MRO-TOOL"]),
    ("P04", "Stores / Warehouse", "Neha Joshi", "NJOSHI", 0.10, ["TSINGH"],
     ["PKG-CORR", "PKG-PLAS", "MRO-TOOL", "CMP-FAST"]),
    ("P05", "Projects / Engineering", "Karthik Iyer", "KIYER", 0.07, ["GRAO", "HVERMA"],
     ["CMP-MECH", "CMP-ELEC", "MRO-SPARE"]),
    ("P06", "IT", "Farah Khan", "FKHAN", 0.04, ["NMENON"], ["SRV-IT"]),
    ("P07", "Admin / HR / Facilities", "Deepak Mehta", "DMEHTA", 0.06, ["PDSOUZA"], ["SRV-FAC", "MRO-TOOL"]),
    ("P08", "Logistics", "Sneha Gupta", "SGUPTA", 0.08, ["KBOSE"], ["SRV-LOG", "PKG-CORR", "PKG-PLAS"]),
]
# default group on the material (MARC-EKGRP) = the department that usually buys it
PGRP = {"RM-STEEL": "P01", "RM-ALUM": "P01", "RM-POLY": "P01", "RM-CHEM": "P01", "CMP-ELEC": "P01",
        "CMP-MECH": "P01", "CMP-FAST": "P01", "CMP-BRG": "P01", "PKG-CORR": "P04", "PKG-PLAS": "P04",
        "MRO-SPARE": "P02", "MRO-LUBE": "P02", "MRO-TOOL": "P02", "SRV-LOG": "P08", "SRV-IT": "P06", "SRV-FAC": "P07"}

mara_rows, makt_rows, marc_rows, mbew_rows = [], [], [], []
mat_info = {}   # MATNR -> (MATKL, MEINS, MAKTX, deleted, direct, mtart)
for i in range(N_MATERIALS):
    grp = rng.choice(list(MATGRP))
    desc, mtart, uom, direct, (pmin, pmax), nouns = MATGRP[grp]
    matnr = f"{(1 if mtart in ('ROH', 'HALB', 'VERP') else 3 if mtart == 'DIEN' else 5)}{i + 1:07d}".zfill(18)
    is_service = mtart == "DIEN"
    variant = "" if is_service else rng.choice(["", " Rev A", " Rev B", " Type-2", " HD", " Std"])
    created = rand_date(date(2016, 1, 1), date(2026, 6, 30))
    n_chg = rng.choices([0, 1, 2, 3], weights=[40, 30, 20, 10])[0]
    change_dates = sorted(rand_date(created, HISTORY_END) for _ in range(n_chg))
    wt_range = {"CMP-FAST": (0.002, 0.08), "CMP-BRG": (0.01, 1.5), "PKG-PLAS": (0.01, 2),
                "PKG-CORR": (0.2, 15), "CMP-ELEC": (0.01, 4), "MRO-TOOL": (0.01, 3)}.get(grp, (0.5, 25))
    net_wt = None if is_service else round(rng.uniform(*wt_range), 3) if uom == "EA" else WEIGHT_UOM[uom]
    deleted = rng.random() < 0.04
    maktx = f"{rng.choice(nouns)}{variant}"
    laeda = max([d for d in change_dates if d <= SNAP], default=created)
    mara_rows.append({
        "MATNR": matnr, "ERSDA": d8(created), "ERNAM": rng.choice(["MDM_BATCH", "SKULKARNI", "PNAIR"]),
        "LAEDA": d8(laeda), "LVORM": x(deleted), "MTART": mtart, "MBRSH": "M", "MATKL": grp,
        "BISMT": f"OLD-{rng.randint(10000, 99999)}" if rng.random() < 0.3 else "",
        "MEINS": uom,
        "BSTME": "BOX" if grp == "CMP-FAST" else "TON" if grp == "RM-STEEL" else "",
        "BRGEW": "" if net_wt is None else round(net_wt * rng.uniform(1.0, 1.15), 3),
        "NTGEW": "" if net_wt is None else net_wt,
        "GEWEI": "" if is_service else "KG",
        "MFRPN": f"MPN-{rng.randint(100000, 999999)}" if mtart in ("HALB", "ERSA") else "",
        "ZZ_HSN_CODE": "" if is_service else rng.choice(["7208", "7210", "7601", "3902", "3208",
                                                          "8544", "8708", "7318", "8482", "4819", "2710"]),
        "ZZ_HAZARDOUS": x(grp in ("RM-CHEM", "MRO-LUBE") and rng.random() < 0.5),
        "XCHPF": x(mtart == "ROH" and grp in ("RM-CHEM", "RM-POLY")),
        "CHANGED_ON": ts(laeda, matnr, "mara"),
    })
    makt_rows.append({"MATNR": matnr, "SPRAS": "E", "MAKTX": maktx})
    mat_info[matnr] = (grp, uom, maktx, deleted, direct, mtart)

    if direct == "Direct":
        mplants = rng.sample([p for p in active_plants if p != "1600"], k=rng.randint(1, 4))
    else:
        mplants = rng.sample(active_plants, k=rng.randint(1, 3))
    base_price = round(rng.uniform(pmin, pmax), 2)
    for w in mplants:
        std = round(base_price * rng.uniform(0.95, 1.05), 2)
        vprsv = "S" if mtart in ("ROH", "HALB", "VERP") else "V"
        marc_rows.append({
            "MATNR": matnr, "WERKS": w,
            "BESKZ": "F" if mtart != "HALB" else rng.choice(["F", "X"]),
            "SOBSL": (rng.choice(["", "", "", "10", "30"]) if direct == "Direct" else ""),
            "DISMM": "ND" if is_service else rng.choice(["PD", "PD", "VB", "V1"]),
            "DISPO": f"M{rng.randint(1, 9):02d}",
            "EKGRP": PGRP[grp] if rng.randint(1, 8) else "",   # draw kept so all other values stay the same
            "PLIFZ": 0 if is_service else rng.choice([3, 5, 7, 10, 14, 21, 30, 45, 60]),
            "WEBAZ": 0 if is_service else rng.choice([0, 1, 1, 2, 3]),
            "MINBE": 0 if is_service else rng.choice([0, 50, 100, 250, 500, 1000]),
            "EISBE": 0 if is_service else rng.choice([0, 20, 50, 100, 200, 500]),
            "BSTMI": 1 if is_service else rng.choice([1, 10, 50, 100, 500]),
            "MAABC": rng.choices(["A", "B", "C"], weights=[2, 3, 5])[0],
            "KORDB": x(direct == "Direct"),
            "LVORM": x(deleted or rng.random() < 0.02),
        })
        mbew_rows.append({
            "MATNR": matnr, "BWKEY": w, "BWTAR": "",
            "BKLAS": {"ROH": "3000", "HALB": "7900", "VERP": "3050", "ERSA": "3040",
                      "HIBE": "3030", "DIEN": "3200"}[mtart],
            "VPRSV": vprsv,
            "STPRS": std if vprsv == "S" else "",
            "VERPR": round(std * rng.uniform(0.97, 1.06), 2),
            "PEINH": 1000 if grp == "CMP-FAST" else 1,
        })

t024 = pd.DataFrame([(g, n, f"+91 20 6600 {100 + i:04d}", b) for i, (g, n, b, *_) in enumerate(DEPARTMENTS)],
                    columns=["EKGRP", "EKNAM", "EKTEL", "ZZ_BUYER_NAME"])
mara = pd.DataFrame(mara_rows)
makt = pd.DataFrame(makt_rows)
marc = pd.DataFrame(marc_rows)
mbew = pd.DataFrame(mbew_rows)

# --------------------------------------------------------------------------- #
# 3. Vendors  (LFA1, LFM1, LFBK) as of SNAP + change documents (CDHDR, CDPOS)
# --------------------------------------------------------------------------- #
# business attribute -> (SAP table, SAP field)
FIELD_MAP = {
    "vendor_name": ("LFA1", "NAME1"), "street": ("LFA1", "STRAS"), "city": ("LFA1", "ORT01"),
    "region": ("LFA1", "REGIO"), "postal_code": ("LFA1", "PSTLZ"), "country": ("LFA1", "LAND1"),
    "tax_number": ("LFA1", "STCD3"), "account_group": ("LFA1", "KTOKK"),
    "purchasing_block": ("LFA1", "SPERM"), "posting_block": ("LFA1", "SPERR"),
    "deletion_flag": ("LFA1", "LOEVM"), "vendor_category": ("LFA1", "ZZ_CATEGORY"),
    "risk_rating": ("LFA1", "ZZ_RISK_RATING"), "is_msme": ("LFA1", "ZZ_MSME"),
    "msme_category": ("LFA1", "ZZ_MSME_CAT"), "is_preferred": ("LFA1", "ZZ_PREFERRED"),
    "payment_terms": ("LFM1", "ZTERM"), "incoterms": ("LFM1", "INCO1"), "order_currency": ("LFM1", "WAERS"),
    "bank_name": ("LFBK", "ZZ_BANK_NAME"), "bank_account_last4": ("LFBK", "BANKN"),
}
TRACKED = list(FIELD_MAP)
EVENTS = [
    ("payment_terms_renegotiated", 30), ("risk_reassessment", 22), ("address_relocation", 12),
    ("bank_details_change", 12), ("incoterms_change", 8), ("preferred_status_change", 10),
    ("purchasing_block", 6), ("name_change_merger", 4), ("msme_registration", 5), ("vendor_deactivated", 4),
]


def make_name(country):
    if country == "IN":
        return f"{rng.choice(NAME_A)} {rng.choice(NAME_B)} {rng.choice(NAME_C)}"
    return f"{rng.choice(NAME_A)} {rng.choice(NAME_B)} {rng.choice(FOREIGN_NAMES[country])}"


def make_tax(country, region):
    if country == "IN":
        letters = "".join(rng.choice("ABCDEFGHJKLMNPQRSTUVWXYZ") for _ in range(5))
        return f"{STATE_GST_CODE.get(region, '27')}{letters}{rng.randint(1000, 9999)}{rng.choice('ABCDEFG')}1Z{rng.randint(1, 9)}"
    return f"{country}{rng.randint(100000000, 999999999)}"


def sap_value(field, v):
    if isinstance(v, bool):
        return x(v)
    if field == "bank_account_last4":
        return bank_account(v)
    return "" if v is None else str(v)


def bank_account(last4):
    return f"{stable_int('acct', last4, mod=10**8):08d}{last4}"


vendors = []       # dicts with static data + versions
cd_rows = []
change_no = 4000000000
for i in range(N_VENDORS):
    lifnr = f"{100000 + i * 7:010d}"
    domestic = rng.random() < 0.8
    if domestic:
        city, region, pin = rng.choice(CITIES_IN)
        country, cur, ktokk = "IN", "INR", "ZDOM"
    else:
        country, city, region, pin, cur = rng.choice(FOREIGN)
        ktokk = "ZIMP"
    cat = rng.choices(list(VENDOR_CATS), weights=[25, 35, 12, 18, 10])[0]
    if cat == "Services" and rng.random() < 0.7:
        ktokk = "ZSRV"
    is_msme = domestic and rng.random() < 0.35
    created = rand_date(date(2012, 1, 1), date(2025, 12, 31))
    current = {
        "vendor_name": make_name(country),
        "street": f"{rng.randint(1, 450)}, {rng.choice(STREETS)}",
        "city": city, "region": region, "postal_code": pin, "country": country,
        "payment_terms": rng.choice(PAYMENT_TERMS[:4]),
        "incoterms": "FOB" if not domestic else rng.choice(["EXW", "FCA", "DAP", "DDP"]),
        "order_currency": cur, "vendor_category": cat,
        "risk_rating": rng.choices(RISK, weights=[55, 35, 10])[0],
        "is_msme": is_msme,
        "msme_category": rng.choice(["Micro", "Small", "Medium"]) if is_msme else None,
        "is_preferred": rng.random() < 0.3,
        "bank_name": rng.choice(BANKS if domestic else BANKS_FOREIGN[country]),
        "bank_account_last4": f"{rng.randint(0, 9999):04d}",
        "tax_number": make_tax(country, region),
        "purchasing_block": False, "posting_block": False, "deletion_flag": False,
        "account_group": ktokk,
    }
    bukrs = "1000" if domestic or rng.random() < 0.6 else rng.choice(["2000", "2100"])
    static = {
        "LIFNR": lifnr, "BUKRS": bukrs, "EKORG": bukrs,
        "supplied": rng.sample(VENDOR_CATS[cat], k=min(2, len(VENDOR_CATS[cat]))),
        "ERDAT": created, "ERNAM": rng.choice(BUYERS),
    }

    start = max(created, HISTORY_START)
    n_changes = rng.choices([0, 1, 2, 3, 4, 5], weights=[20, 25, 25, 15, 10, 5])[0]
    dates = sorted({rand_date(start + timedelta(days=30), HISTORY_END) for _ in range(n_changes)}
                   ) if start + timedelta(days=30) < HISTORY_END else []
    versions = [(created, "initial_load", dict(current))]
    deactivated = False
    for d in dates:
        if deactivated:
            break
        ev = rng.choices([e for e, _ in EVENTS], weights=[w for _, w in EVENTS])[0]
        new = dict(current)
        if ev == "payment_terms_renegotiated":
            new["payment_terms"] = rng.choice([p for p in PAYMENT_TERMS if p != current["payment_terms"]])
        elif ev == "risk_reassessment":
            new["risk_rating"] = rng.choice([r for r in RISK if r != current["risk_rating"]])
        elif ev == "address_relocation":
            if country == "IN":
                c, r, p = rng.choice([z for z in CITIES_IN if z[0] != current["city"]])
            else:
                c, r, p = current["city"], current["region"], current["postal_code"]
            new.update(street=f"{rng.randint(1, 450)}, {rng.choice(STREETS)}", city=c, region=r, postal_code=p)
        elif ev == "bank_details_change":
            new["bank_name"] = rng.choice(BANKS if domestic else BANKS_FOREIGN[country])
            new["bank_account_last4"] = f"{rng.randint(0, 9999):04d}"
        elif ev == "incoterms_change":
            new["incoterms"] = rng.choice([z for z in INCOTERMS if z != current["incoterms"]])
        elif ev == "preferred_status_change":
            new["is_preferred"] = not current["is_preferred"]
        elif ev == "purchasing_block":
            new["purchasing_block"] = not current["purchasing_block"]
        elif ev == "name_change_merger":
            new["vendor_name"] = make_name(country)
            new["tax_number"] = make_tax(country, current["region"])
        elif ev == "msme_registration":
            if country != "IN":
                continue
            new["is_msme"] = True
            new["msme_category"] = rng.choice(["Micro", "Small", "Medium"])
        elif ev == "vendor_deactivated":
            new.update(purchasing_block=True, posting_block=True, deletion_flag=True)
            deactivated = True
        if new == current:
            continue
        change_no += 1
        user = rng.choice(BUYERS + ["MDG_WF"])
        when = datetime.combine(d, datetime.min.time()) + timedelta(seconds=rng.randint(9 * 3600, 19 * 3600))
        changed = [f for f in TRACKED if new[f] != current[f]]
        tcode = "XK02" if any(FIELD_MAP[f][0] == "LFBK" or f == "tax_number" for f in changed) else "MK02"
        for f in changed:
            tab, fname = FIELD_MAP[f]
            cd_rows.append({
                "CHANGENR": str(change_no), "OBJECTCLAS": "KRED", "OBJECTID": lifnr,
                "USERNAME": user, "UDATE": when.strftime("%Y%m%d"), "UTIME": when.strftime("%H%M%S"),
                "TCODE": tcode, "TABNAME": tab, "FNAME": fname, "CHNGIND": "U",
                "VALUE_OLD": sap_value(f, current[f]), "VALUE_NEW": sap_value(f, new[f]),
                "_when": when, "_event": ev,
            })
        versions.append((d, ev, new))
        current = new
    vendors.append((static, versions))

lfa1_rows, lfm1_rows, lfbk_rows, cand_vendors = [], [], [], []
for static, versions in vendors:
    if static["ERDAT"] > SNAP:
        continue
    # version valid on SNAP, and the last date each table changed
    asof = [v for v in versions if v[0] <= SNAP]
    attrs = asof[-1][2]
    last_chg = {"LFA1": asof[0][0], "LFM1": asof[0][0], "LFBK": asof[0][0]}
    for prev, cur in zip(asof, asof[1:]):
        for f in TRACKED:
            if prev[2][f] != cur[2][f]:
                last_chg[FIELD_MAP[f][0]] = cur[0]
    lifnr = static["LIFNR"]
    lfa1_rows.append({
        "LIFNR": lifnr, "LAND1": attrs["country"], "NAME1": attrs["vendor_name"],
        "ORT01": attrs["city"], "PSTLZ": attrs["postal_code"], "REGIO": attrs["region"],
        "STRAS": attrs["street"], "STCD3": attrs["tax_number"], "KTOKK": attrs["account_group"],
        "ERDAT": d8(static["ERDAT"]), "ERNAM": static["ERNAM"],
        "SPERM": x(attrs["purchasing_block"]), "SPERR": x(attrs["posting_block"]),
        "LOEVM": x(attrs["deletion_flag"]),
        "ZZ_CATEGORY": attrs["vendor_category"], "ZZ_RISK_RATING": attrs["risk_rating"],
        "ZZ_MSME": x(attrs["is_msme"]), "ZZ_MSME_CAT": attrs["msme_category"] or "",
        "ZZ_PREFERRED": x(attrs["is_preferred"]), "ZZ_SUPPLIED_MATKL": ";".join(static["supplied"]),
        "CHANGED_ON": ts(last_chg["LFA1"], lifnr, "lfa1"),
    })
    lfm1_rows.append({
        "LIFNR": lifnr, "EKORG": static["EKORG"], "WAERS": attrs["order_currency"],
        "ZTERM": attrs["payment_terms"], "INCO1": attrs["incoterms"], "ERDAT": d8(static["ERDAT"]),
        "CHANGED_ON": ts(last_chg["LFM1"], lifnr, "lfm1"),
    })
    lfbk_rows.append({
        "LIFNR": lifnr, "BANKS": attrs["country"],
        "BANKL": f"{attrs['bank_name'][:4].upper()}{stable_int(attrs['bank_name'], mod=10**7):07d}",
        "BANKN": bank_account(attrs["bank_account_last4"]), "ZZ_BANK_NAME": attrs["bank_name"],
        "CHANGED_ON": ts(last_chg["LFBK"], lifnr, "lfbk"),
    })

lfa1, lfm1, lfbk = pd.DataFrame(lfa1_rows), pd.DataFrame(lfm1_rows), pd.DataFrame(lfbk_rows)
cd = pd.DataFrame(cd_rows)
cd = cd[cd["_when"].dt.date <= SNAP].copy()
cd["CHANGED_ON"] = cd["_when"].dt.strftime("%Y-%m-%d %H:%M:%S")
cdhdr = (cd[["CHANGENR", "OBJECTCLAS", "OBJECTID", "USERNAME", "UDATE", "UTIME", "TCODE", "CHANGED_ON"]]
         .drop_duplicates("CHANGENR"))
cdpos = cd[["CHANGENR", "OBJECTCLAS", "OBJECTID", "TABNAME", "FNAME", "CHNGIND",
            "VALUE_OLD", "VALUE_NEW", "CHANGED_ON"]]

# --------------------------------------------------------------------------- #
# 4. Exchange rates  (TCURR)  - monthly, type M, foreign currency -> INR
#    GDATU is stored INVERTED in SAP: 99999999 - YYYYMMDD
# --------------------------------------------------------------------------- #
BASE_RATE = {"EUR": 90.0, "USD": 84.0, "CNY": 11.6, "JPY": 0.56, "SGD": 62.0}
tcurr_rows = []
m = date(2026, 1, 1)
while m <= SNAP:
    for cur, base in BASE_RATE.items():
        drift = 1 + (stable_int("fx", cur, m, mod=4001) - 2000) / 100000   # +/- 2%
        tcurr_rows.append({
            "KURST": "M", "FCURR": cur, "TCURR": "INR",
            "GDATU": str(99999999 - int(m.strftime("%Y%m%d"))),
            "UKURS": round(base * drift, 5), "FFACT": 1, "TFACT": 1,
            "CHANGED_ON": ts(m, cur, "tcurr"),
        })
    m = (m.replace(day=28) + timedelta(days=4)).replace(day=1)
tcurr = pd.DataFrame(tcurr_rows)

# --------------------------------------------------------------------------- #
# 5. Simulation support for the PO generator (snapshot-independent)
#    department x vendor x material x plant combinations a PO can use.
# --------------------------------------------------------------------------- #
price = {(r["MATNR"], r["BWKEY"]): (r["STPRS"] if r["VPRSV"] == "S" else r["VERPR"], r["PEINH"])
         for r in mbew_rows}
marc_ok = [r for r in marc_rows if r["WERKS"] in PO_PLANTS and not r["LVORM"]
           and not mat_info[r["MATNR"]][3]]
cands = []
for ekgrp, dept, *_rest, groups in DEPARTMENTS:
    for static, versions in vendors:
        final = versions[-1][2]
        attrs = ([v for v in versions if v[0] <= SIM_START] or versions[:1])[-1][2]
        if static["EKORG"] != "1000" or final["deletion_flag"]:
            continue
        k = 0
        for r in marc_ok:
            grp, uom, maktx, deleted, direct, mtart = mat_info[r["MATNR"]]
            if grp not in groups or grp not in static["supplied"]:
                continue
            netpr, peinh = price[(r["MATNR"], r["WERKS"])]
            cands.append({
                "DEPT_EKGRP": ekgrp, "LIFNR": static["LIFNR"], "CAND_NO": k, "MATNR": r["MATNR"],
                "WERKS": r["WERKS"], "MATKL": grp, "MEINS": uom, "TXZ01": maktx, "SPEND_TYPE": direct,
                "NETPR_INR": netpr, "PEINH": peinh, "EKGRP": r["EKGRP"],
                "LGORT": STORAGE_LOCS[stable_int(r["MATNR"], r["WERKS"], mod=len(STORAGE_LOCS))],
                "PLIFZ": r["PLIFZ"] if mtart != "DIEN" else 30,
                "LAND1": attrs["country"], "WAERS": attrs["order_currency"],
                "ZTERM": attrs["payment_terms"], "INCO1": attrs["incoterms"],
            })
            k += 1
cand = pd.DataFrame(cands)
# vendor rank per department: a stable shuffle, so the skew in the PO generator favours random vendors
cand["VENDOR_RANK"] = 0
for g, sub in cand.groupby("DEPT_EKGRP"):
    order = sorted(sub["LIFNR"].unique(), key=lambda v: stable_int("rank", g, v))
    cand.loc[sub.index, "VENDOR_RANK"] = sub["LIFNR"].map({v: n for n, v in enumerate(order)})
cand["N_CAND"] = cand.groupby(["DEPT_EKGRP", "LIFNR"])["CAND_NO"].transform("count")
cand["FX_TO_INR"] = cand["WAERS"].map(lambda c: 1.0 if c == "INR" else BASE_RATE[c])
departments = pd.DataFrame([{
    "EKGRP": g, "DEPARTMENT": d, "BUYER": uid, "PO_SHARE": share, "REQUISITIONERS": ";".join(reqs),
    "N_VENDORS": cand.loc[cand.DEPT_EKGRP == g, "LIFNR"].nunique(),
} for g, d, _b, uid, share, reqs, _grps in DEPARTMENTS])
assert (departments.N_VENDORS > 0).all(), departments

# --------------------------------------------------------------------------- #
# Write
# --------------------------------------------------------------------------- #
for name, df in [("t001", t001), ("t001k", t001k), ("t001w", t001w), ("t024", t024), ("mara", mara), ("makt", makt),
                 ("marc", marc), ("mbew", mbew), ("lfa1", lfa1), ("lfm1", lfm1), ("lfbk", lfbk),
                 ("cdhdr", cdhdr), ("cdpos", cdpos), ("tcurr", tcurr)]:
    write(df, name)
write(cand, "po_candidates", OUT / "_sim_support" / "po_candidates")
write(departments, "departments", OUT / "_sim_support" / "departments")
print(f"snapshot={SNAP} vendors_for_pos={cand.LIFNR.nunique()} candidate_rows={len(cand)}")
print(departments[["EKGRP", "DEPARTMENT", "PO_SHARE", "N_VENDORS"]].to_string(index=False))
