"""
Synthetic SAP procurement master data generator.

Outputs (CSV, in ./output):
  plant_master.csv            <- T001W  (+ T001K/T024W style attributes)
  material_master.csv         <- MARA + MAKT  (general / client level)
  material_plant.csv          <- MARC + MBEW  (plant level: MRP, purchasing, valuation)
  vendor_master_scd2.csv      <- LFA1 + LFB1 + LFM1, SCD Type 2 history
  vendor_change_log.csv       <- CDHDR/CDPOS-style field-level change log that drives the SCD2

Deterministic: same SEED -> same data.
"""
import hashlib
import os
import random
from datetime import date, datetime, timedelta
from pathlib import Path
from resources.dev.config import landing_path_master_data

import pandas as pd

SEED = 42
N_VENDORS = 200
N_MATERIALS = 500
HISTORY_START = date(2022, 1, 1)
HISTORY_END = date(2026, 11, 30)
HIGH_DATE = date(9999, 12, 31)
OUT = Path(landing_path_master_data)

rng = random.Random(SEED)
os.makedirs(OUT, exist_ok=True)


def rand_date(a: date, b: date) -> date:
    return a + timedelta(days=rng.randint(0, (b - a).days))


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

# vendor category -> material groups it supplies
VENDOR_CATS = {
    "Raw Material": ["RM-STEEL", "RM-POLY", "RM-CHEM", "RM-ALUM"],
    "Components": ["CMP-ELEC", "CMP-MECH", "CMP-FAST", "CMP-BRG"],
    "Packaging": ["PKG-CORR", "PKG-PLAS"],
    "MRO": ["MRO-SPARE", "MRO-LUBE", "MRO-TOOL"],
    "Services": ["SRV-LOG", "SRV-IT", "SRV-FAC"],
}
PAYMENT_TERMS = ["Z030", "Z045", "Z060", "Z090", "Z015", "Z000"]  # net days
PT_DESC = {"Z000": "Immediate", "Z015": "Net 15", "Z030": "Net 30", "Z045": "Net 45",
           "Z060": "Net 60", "Z090": "Net 90"}
INCOTERMS = ["EXW", "FCA", "FOB", "CIF", "DAP", "DDP"]
RISK = ["Low", "Medium", "High"]
BANKS = ["HDFC Bank", "ICICI Bank", "State Bank of India", "Axis Bank", "Kotak Mahindra Bank"]
BANKS_FOREIGN = {"DE": ["Deutsche Bank", "Commerzbank"], "CN": ["Bank of China", "ICBC"],
                 "US": ["JPMorgan Chase", "Citibank"], "JP": ["MUFG Bank"], "SG": ["DBS Bank"]}
BUYERS = ["RSHARMA", "APATIL", "KIYER", "MREDDY", "SGUPTA", "NJOSHI", "DMEHTA"]

# --------------------------------------------------------------------------- #
# 1. Plant master  (T001W)
# --------------------------------------------------------------------------- #
PLANTS = [
    # plant, name, cocode, city, state, pin, category, purch_org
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
COCODE = {"1000": ("IN", "INR", "Asia/Kolkata", "IN"),
          "2000": ("DE", "EUR", "Europe/Berlin", "DE"),
          "2100": ("CN", "CNY", "Asia/Shanghai", "CN")}

plant_rows = []
for w, name, bukrs, city, state, pin, cat, ekorg in PLANTS:
    country, cur, tz, cal = COCODE[bukrs]
    active = w != "1900"
    plant_rows.append({
        "plant_id": w,                         # WERKS
        "plant_name": name,                    # NAME1
        "company_code": bukrs,                 # BUKRS (via T001K)
        "company_name": {"1000": "Acme Mobility India Pvt Ltd",
                         "2000": "Acme Mobility Europe GmbH",
                         "2100": "Acme Mobility (Suzhou) Co., Ltd"}[bukrs],
        "purchasing_org": ekorg,               # EKORG (via T024W)
        "valuation_area": w,                   # BWKEY
        "plant_category": cat,
        "street": rng.choice(STREETS),
        "city": city,                          # ORT01
        "region": state,                       # REGIO
        "postal_code": pin,                    # PSTLZ
        "country": country,                    # LAND1
        "local_currency": cur,
        "time_zone": tz,
        "factory_calendar": cal,               # FABKL
        "gstin": (f"{STATE_GST_CODE[state]}AACCA{rng.randint(1000,9999)}A1Z{rng.randint(1,9)}"
                  if country == "IN" else None),
        "is_active": active,
        "valid_from": date(2015, 4, 1).isoformat() if w != "1300" else date(2023, 7, 1).isoformat(),
        "valid_to": HIGH_DATE.isoformat() if active else date(2024, 3, 31).isoformat(),
    })
plants = pd.DataFrame(plant_rows)
active_mfg_plants = [p["plant_id"] for p in plant_rows
                     if p["is_active"] and p["plant_category"] in ("Manufacturing", "R&D", "Distribution Center")]

# --------------------------------------------------------------------------- #
# 2. Material master  (MARA + MAKT)
# --------------------------------------------------------------------------- #
MATGRP = {
    # group: (desc, MTART, base UoM, direct/indirect, (min,max) std price INR, nouns)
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

mat_rows, marc_rows = [], []
for i in range(N_MATERIALS):
    grp = rng.choice(list(MATGRP))
    desc, mtart, uom, direct, (pmin, pmax), nouns = MATGRP[grp]
    matnr = f"{(1 if mtart in ('ROH','HALB','VERP') else 3 if mtart == 'DIEN' else 5)}{i+1:07d}"
    is_service = mtart == "DIEN"
    variant = "" if is_service else rng.choice(["", " Rev A", " Rev B", " Type-2", " HD", " Std"])
    created = rand_date(date(2016, 1, 1), date(2026, 6, 30))
    changed = rand_date(created, HISTORY_END)
    wt_range = {"CMP-FAST": (0.002, 0.08), "CMP-BRG": (0.01, 1.5), "PKG-PLAS": (0.01, 2),
                "PKG-CORR": (0.2, 15), "CMP-ELEC": (0.01, 4), "MRO-TOOL": (0.01, 3)}.get(grp, (0.5, 25))
    net_wt = None if is_service else round(rng.uniform(*wt_range), 3) if uom == "EA" else WEIGHT_UOM[uom]
    deleted = rng.random() < 0.04
    mat_rows.append({
        "material_id": matnr,                                # MATNR
        "material_desc": f"{rng.choice(nouns)}{variant}",    # MAKTX
        "material_type": mtart,                              # MTART
        "industry_sector": "M",                              # MBRSH
        "material_group": grp,                               # MATKL
        "material_group_desc": desc,                         # T023T-WGBEZ
        "spend_category": direct,                            # derived: Direct / Indirect
        "base_uom": uom,                                     # MEINS
        "order_uom": ("BOX" if grp == "CMP-FAST" else "TON" if grp.startswith("RM-STEEL") else uom),  # BSTME
        "order_uom_conversion": (100 if grp == "CMP-FAST" else 1000 if grp.startswith("RM-STEEL") else 1),
        "gross_weight": None if net_wt is None else round(net_wt * rng.uniform(1.0, 1.15), 3),  # BRGEW
        "net_weight": net_wt,                                # NTGEW
        "weight_unit": None if is_service else "KG",         # GEWEI
        "old_material_number": f"OLD-{rng.randint(10000,99999)}" if rng.random() < 0.3 else None,  # BISMT
        "manufacturer_part_number": f"MPN-{rng.randint(100000,999999)}" if mtart in ("HALB", "ERSA") else None,  # MFRPN
        "hsn_code": None if is_service else rng.choice(["7208", "7210", "7601", "3902", "3208",
                                                        "8544", "8708", "7318", "8482", "4819", "2710"]),
        "is_hazardous": grp in ("RM-CHEM", "MRO-LUBE") and rng.random() < 0.5,
        "is_batch_managed": mtart in ("ROH",) and grp in ("RM-CHEM", "RM-POLY"),  # XCHPF
        "deletion_flag": deleted,                            # LVORM
        "created_on": created.isoformat(),                   # ERSDA
        "created_by": rng.choice(["MDM_BATCH", "SKULKARNI", "PNAIR"]),  # ERNAM
        "last_changed_on": changed.isoformat(),              # LAEDA
    })

    # --- plant extension (MARC + MBEW) ---
    if direct == "Direct":
        mplants = rng.sample([p for p in active_mfg_plants if p != "1600"], k=rng.randint(1, 4))
    else:
        mplants = rng.sample(active_mfg_plants, k=rng.randint(1, 3))
    base_price = round(rng.uniform(pmin, pmax), 2)
    for w in mplants:
        std = round(base_price * rng.uniform(0.95, 1.05), 2)
        price_ctrl = "S" if mtart in ("ROH", "HALB", "VERP") else "V"
        marc_rows.append({
            "material_id": matnr,                                     # MATNR
            "plant_id": w,                                            # WERKS
            "procurement_type": "F" if mtart != "HALB" else rng.choice(["F", "X"]),  # BESKZ (F=external)
            "special_procurement": rng.choice([None, None, None, "10", "30"]) if direct == "Direct" else None,  # SOBSL
            "mrp_type": ("ND" if is_service else rng.choice(["PD", "PD", "VB", "V1"])),  # DISMM
            "mrp_controller": f"M{rng.randint(1,9):02d}",             # DISPO
            "purchasing_group": f"P{rng.randint(1,8):02d}",           # EKGRP
            "planned_delivery_days": 0 if is_service else rng.choice([3, 5, 7, 10, 14, 21, 30, 45, 60]),  # PLIFZ
            "gr_processing_days": 0 if is_service else rng.choice([0, 1, 1, 2, 3]),  # WEBAZ
            "reorder_point": 0 if is_service else rng.choice([0, 50, 100, 250, 500, 1000]),  # MINBE
            "safety_stock": 0 if is_service else rng.choice([0, 20, 50, 100, 200, 500]),  # EISBE
            "min_lot_size": 1 if is_service else rng.choice([1, 10, 50, 100, 500]),  # BSTMI
            "abc_indicator": rng.choices(["A", "B", "C"], weights=[2, 3, 5])[0],  # MAABC
            "source_list_required": direct == "Direct",               # KORDB
            "valuation_class": {"ROH": "3000", "HALB": "7900", "VERP": "3050", "ERSA": "3040",
                                "HIBE": "3030", "DIEN": "3200"}[mtart],  # BKLAS
            "price_control": price_ctrl,                              # VPRSV
            "standard_price": std if price_ctrl == "S" else None,     # STPRS
            "moving_avg_price": round(std * rng.uniform(0.97, 1.06), 2),  # VERPR
            "price_unit": 1000 if grp == "CMP-FAST" else 1,           # PEINH
            "currency": plants.set_index("plant_id").loc[w, "local_currency"],
            "plant_deletion_flag": deleted or rng.random() < 0.02,    # MARC-LVORM
        })

materials = pd.DataFrame(mat_rows)
material_plant = pd.DataFrame(marc_rows)

# --------------------------------------------------------------------------- #
# 3. Vendor master with SCD Type 2 history  (LFA1 + LFB1 + LFM1)
# --------------------------------------------------------------------------- #
# Attributes tracked as Type 2 (a change creates a new version)
SCD2_COLS = ["vendor_name", "street", "city", "region", "postal_code", "country",
             "payment_terms", "incoterms", "order_currency", "vendor_category",
             "risk_rating", "is_msme", "msme_category", "is_preferred",
             "bank_name", "bank_account_last4", "tax_number", "purchasing_block",
             "posting_block", "deletion_flag", "account_group"]

# realistic change events: (event, weight, fields touched)
EVENTS = [
    ("payment_terms_renegotiated", 30, ["payment_terms"]),
    ("risk_reassessment", 22, ["risk_rating"]),
    ("address_relocation", 12, ["street", "city", "region", "postal_code"]),
    ("bank_details_change", 12, ["bank_name", "bank_account_last4"]),
    ("incoterms_change", 8, ["incoterms"]),
    ("preferred_status_change", 10, ["is_preferred"]),
    ("purchasing_block", 6, ["purchasing_block"]),
    ("name_change_merger", 4, ["vendor_name", "tax_number"]),
    ("msme_registration", 5, ["is_msme", "msme_category"]),
    ("vendor_deactivated", 4, ["purchasing_block", "posting_block", "deletion_flag"]),
]


def make_name(country):
    if country == "IN":
        return f"{rng.choice(NAME_A)} {rng.choice(NAME_B)} {rng.choice(NAME_C)}"
    return f"{rng.choice(NAME_A)} {rng.choice(NAME_B)} {rng.choice(FOREIGN_NAMES[country])}"


def make_tax(country, region):
    if country == "IN":
        letters = "".join(rng.choice("ABCDEFGHJKLMNPQRSTUVWXYZ") for _ in range(5))
        return f"{STATE_GST_CODE.get(region, '27')}{letters}{rng.randint(1000,9999)}{rng.choice('ABCDEFG')}1Z{rng.randint(1,9)}"
    return f"{country}{rng.randint(100000000, 999999999)}"


def row_hash(rec):
    payload = "|".join(str(rec[c]) for c in SCD2_COLS)
    return hashlib.md5(payload.encode()).hexdigest()


vendor_versions, change_log = [], []
change_no = 4000000000
for i in range(N_VENDORS):
    lifnr = f"{100000 + i * 7:010d}"
    domestic = rng.random() < 0.8
    if domestic:
        city, region, pin = rng.choice(CITIES_IN)
        country, cur = "IN", "INR"
        account_group = "ZDOM"
    else:
        country, city, region, pin, cur = rng.choice(FOREIGN)
        account_group = "ZIMP"
    cat = rng.choices(list(VENDOR_CATS), weights=[25, 35, 12, 18, 10])[0]
    if cat == "Services" and rng.random() < 0.7:
        account_group = "ZSRV"
    is_msme = domestic and rng.random() < 0.35
    created = rand_date(date(2012, 1, 1), date(2025, 12, 31))

    current = {
        "vendor_name": make_name(country),
        "street": f"{rng.randint(1, 450)}, {rng.choice(STREETS)}",
        "city": city, "region": region, "postal_code": pin, "country": country,
        "payment_terms": rng.choice(PAYMENT_TERMS[:4]),
        "incoterms": "FOB" if not domestic else rng.choice(["EXW", "FCA", "DAP", "DDP"]),
        "order_currency": cur,
        "vendor_category": cat,
        "risk_rating": rng.choices(RISK, weights=[55, 35, 10])[0],
        "is_msme": is_msme,
        "msme_category": rng.choice(["Micro", "Small", "Medium"]) if is_msme else None,
        "is_preferred": rng.random() < 0.3,
        "bank_name": rng.choice(BANKS if domestic else BANKS_FOREIGN[country]),
        "bank_account_last4": f"{rng.randint(0, 9999):04d}",
        "tax_number": make_tax(country, region),
        "purchasing_block": False, "posting_block": False, "deletion_flag": False,
        "account_group": account_group,
    }
    static = {
        "vendor_id": lifnr,                            # LIFNR
        "company_code": "1000" if domestic or rng.random() < 0.6 else rng.choice(["2000", "2100"]),  # LFB1-BUKRS
        "purchasing_org": None,                        # LFM1-EKORG, filled below
        "reconciliation_account": "211000" if domestic else "211100",  # LFB1-AKONT
        "supplied_material_groups": ";".join(rng.sample(VENDOR_CATS[cat], k=min(2, len(VENDOR_CATS[cat])))),
        "vendor_created_on": created.isoformat(),      # LFA1-ERDAT
        "vendor_created_by": rng.choice(BUYERS),       # LFA1-ERNAM
    }
    static["purchasing_org"] = {"1000": "1000", "2000": "2000", "2100": "2100"}[static["company_code"]]

    # choose change dates
    start = max(created, HISTORY_START)
    n_changes = rng.choices([0, 1, 2, 3, 4, 5], weights=[20, 25, 25, 15, 10, 5])[0]
    dates = sorted({rand_date(start + timedelta(days=30), HISTORY_END) for _ in range(n_changes)}
                   ) if start + timedelta(days=30) < HISTORY_END else []

    versions = [(created, "initial_load", dict(current))]
    deactivated = False
    for d in dates:
        if deactivated:
            break
        ev, _, fields = rng.choices(EVENTS, weights=[e[1] for e in EVENTS])[0]
        new = dict(current)
        if ev == "payment_terms_renegotiated":
            new["payment_terms"] = rng.choice([p for p in PAYMENT_TERMS if p != current["payment_terms"]])
        elif ev == "risk_reassessment":
            new["risk_rating"] = rng.choice([r for r in RISK if r != current["risk_rating"]])
        elif ev == "address_relocation":
            if country == "IN":
                c, r, p = rng.choice([x for x in CITIES_IN if x[0] != current["city"]])
            else:
                c, r, p = current["city"], current["region"], current["postal_code"]
            new.update(street=f"{rng.randint(1, 450)}, {rng.choice(STREETS)}", city=c, region=r, postal_code=p)
        elif ev == "bank_details_change":
            new["bank_name"] = rng.choice(BANKS if domestic else BANKS_FOREIGN[country])
            new["bank_account_last4"] = f"{rng.randint(0, 9999):04d}"
        elif ev == "incoterms_change":
            new["incoterms"] = rng.choice([x for x in INCOTERMS if x != current["incoterms"]])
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
        # field-level change log (CDHDR / CDPOS)
        change_no += 1
        user = rng.choice(BUYERS + ["MDG_WF"])
        ts = datetime.combine(d, datetime.min.time()) + timedelta(seconds=rng.randint(9 * 3600, 19 * 3600))
        for f in SCD2_COLS:
            if new[f] != current[f]:
                change_log.append({
                    "change_number": str(change_no),       # CDHDR-CHANGENR
                    "object_class": "KRED",                # CDHDR-OBJECTCLAS
                    "vendor_id": lifnr,                    # CDHDR-OBJECTID
                    "changed_at": ts.isoformat(sep=" "),   # UDATE + UTIME
                    "changed_by": user,                    # USERNAME
                    "transaction_code": "MK02" if f not in ("bank_name", "bank_account_last4", "tax_number") else "XK02",  # TCODE
                    "change_event": ev,
                    "field_name": f,                       # CDPOS-FNAME (business name)
                    "change_indicator": "U",               # CDPOS-CHNGIND
                    "old_value": current[f],               # VALUE_OLD
                    "new_value": new[f],                   # VALUE_NEW
                })
        versions.append((d, ev, new))
        current = new

    # emit SCD2 rows
    for v_idx, (eff_from, reason, attrs) in enumerate(versions):
        eff_to = (versions[v_idx + 1][0] - timedelta(days=1)) if v_idx + 1 < len(versions) else HIGH_DATE
        rec = {**static, **attrs}
        rec.update({
            "payment_terms_desc": PT_DESC[attrs["payment_terms"]],
            "version_number": v_idx + 1,
            "effective_from": eff_from.isoformat(),
            "effective_to": eff_to.isoformat(),
            "is_current": v_idx + 1 == len(versions),
            "change_reason": reason,
            "record_hash": row_hash(attrs),
            "source_system": "S4P_100",
        })
        vendor_versions.append(rec)

vendors = pd.DataFrame(vendor_versions)
vendors.insert(0, "vendor_sk", range(1, len(vendors) + 1))   # surrogate key
vendors["dw_load_ts"] = "2026-12-03 02:00:00"

VENDOR_COL_ORDER = [
    "vendor_sk", "vendor_id", "version_number", "vendor_name", "account_group", "vendor_category",
    "supplied_material_groups", "street", "city", "region", "postal_code", "country", "tax_number",
    "company_code", "reconciliation_account", "purchasing_org", "payment_terms", "payment_terms_desc",
    "incoterms", "order_currency", "bank_name", "bank_account_last4", "is_msme", "msme_category",
    "is_preferred", "risk_rating", "purchasing_block", "posting_block", "deletion_flag",
    "vendor_created_on", "vendor_created_by",
    "effective_from", "effective_to", "is_current", "change_reason", "record_hash",
    "source_system", "dw_load_ts",
]
vendors = vendors[VENDOR_COL_ORDER]
change_log = pd.DataFrame(change_log)

# --------------------------------------------------------------------------- #
# Write
# --------------------------------------------------------------------------- #
plants.to_csv(f"{OUT}/plant_master.csv", index=False)
materials.to_csv(f"{OUT}/material_master.csv", index=False)
material_plant.to_csv(f"{OUT}/material_plant.csv", index=False)
vendors.to_csv(f"{OUT}/vendor_master_scd2.csv", index=False)
change_log.to_csv(f"{OUT}/vendor_change_log.csv", index=False)

print(f"plants={len(plants)} materials={len(materials)} material_plant={len(material_plant)} "
      f"vendor_versions={len(vendors)} distinct_vendors={vendors.vendor_id.nunique()} "
      f"change_log_rows={len(change_log)}")