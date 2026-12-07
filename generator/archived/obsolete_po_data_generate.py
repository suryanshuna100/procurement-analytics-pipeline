import sys
from pathlib import Path
import os
from utility.logging_config import logger
# PROJECT_ROOT = Path.cwd()

# # If notebook is running inside generator/, move one level up
# if not (PROJECT_ROOT / "utility").exists():
#     PROJECT_ROOT = PROJECT_ROOT.parent

# sys.path.insert(0, str(PROJECT_ROOT))

# logger("Project root:", PROJECT_ROOT)

"""
Synthetic S/4HANA "PO item monitor" generator (PySpark, runs on Databricks).

All values are generated from hash-based pseudo-randomness, so the job is
fully parallel, deterministic (same SEED -> same data) and needs no shuffle.
Output mimics the Fiori export: display headers, dd.MM.yyyy dates,
"464.00 INR" / "10 PC" strings. Parsing those is your silver-layer job.

Usage (Databricks notebook): set the config below, then run the file.
Start with TARGET_GB = 1, check runtime, then scale up.
"""

from pyspark.sql import SparkSession, functions as F
from datetime import date
from utility.spark_session import spark_session
from utility.logging_config import logger
from resources.dev.config import landing_path, processing_date




# ---------------- config ----------------
OUT_PATH      = landing_path  # UC Volume or ADLS/S3 path
SNAPSHOT_DATE = processing_date     # becomes dt=... folder
TARGET_GB     = 1.0                   # approximate output size
ROW_BYTES     = 750                   # calibrate after a small run
ITEMS_PER_PO  = 4
N_SUPPLIERS   = 3000
N_MATERIALS   = 20000
SEED          = 42
DIRTY_PCT     = 0.01                  # share of rows with deliberate defects
MAX_RECORDS_PER_FILE = 2_000_000
NEW_PO_COUNT = 4500             # New POs generated per snapshot
MAX_DELIVERY_RATE = 0.20         # Max portion of open qty delivered per run
MAX_INVOICE_RATE = 0.30          # Max portion of delivered-uninvoiced qty invoiced
CLOSE_PO_PROBABILITY = 0.05      # Probability of completing a PO item
# ----------------------------------------

# spark = (SparkSession.builder
        #  .appName("po_generator")
        #  .master("spark://spark-master:7077")
        #  .config("spark.executor.cores", "2")
        #  .config("spark.cores.max", "4")
        #  .config("spark.executor.memory", "3g")        # 2g works for 1 GB output, more is safer
        #  .config("spark.driver.memory", "2g")
        #  .config("spark.sql.shuffle.partitions", "8")
        #  .getOrCreate())

spark = spark_session("po_data_generator", use_delta=False)

N = int(TARGET_GB * 1024**3 / ROW_BYTES)
print(f"Target rows: {N:,}")

COLUMNS = [
    "Purchase Order", "Item", "Material", "Supplier", "Next Schedule Line Date",
    "Order Quantity", "Quantity to be Delivered", "Order Status", "Net Order Value",
    "Value to be Invoiced", "Account Assignment Category",
    "Central Purchasing Block on Supplier", "Company Code", "Created By", "Created On",
    "Delivered Quantity", "Delivered Value", "Delivery Complete",
    "End of Performance Period", "Expected Value", "Final Invoice",
    "Fully Delivered & Invoiced", "Goods Receipt",
    "Goods-Receipt-Based Invoice Verification", "Info Record Update", "Invoice Receipt",
    "Invoiced Quantity", "Invoiced Value", "Item Category", "Item Count",
    "Material Group", "Material Number", "Net Order Price", "Next Inbound Delivery Date",
    "Next Inbound Delivery Quantity", "Next Order Acknowledgement Date",
    "Next Order Acknowledgement Quantity", "Next Schedule Line Quantity",
    "Non-Valuated Goods Receipt", "Order Currency", "Order Date", "Order Type",
    "Order Unit", "Overall Limit", "Plant", "Price Unit", "Product Type Group",
    "Purchase Contract", "Purchase Contract Item", "Purchase Order Item",
    "Purchase Requisition", "Purchase Requisition Item", "Purchasing Category",
    "Purchasing Group", "Purchasing Info Record", "Purchasing Organization",
    "Purchasing Organization Name", "Quantity to be Invoiced", "Request For Quotation",
    "Request For Quotation Item", "Requirement Tracking Number", "Requisitioner",
    "Returns Item", "Service Performer", "Short Text", "Start of Performance Period",
    "Storage Location", "Supplier ID", "Supplier Quotation", "Supplier Quotation Item",
    "Supplying Plant", "Value to be Delivered",
]


def rnd(col, salt):
    """Deterministic pseudo-random in [0,1) from a column + salt."""
    return (F.abs(F.xxhash64(col, F.lit(f"{SEED}-{salt}"))) % 1_000_000) / 1_000_000.0


def pick(options, r):
    arr = F.array(*[F.lit(o) for o in options])
    return F.element_at(arr, (F.floor(r * len(options)) + 1).cast("int"))


def money(c):
    return F.concat(F.format_number(c, 2), F.lit(" INR"))


def qty(c):
    return F.concat(c.cast("long").cast("string"), F.lit(" PC"))


def dt(c):
    return F.date_format(c, "dd.MM.yyyy")


def yn(cond):
    return F.when(cond, "Yes").otherwise("No")


# ---------- keys: PO header = id // ITEMS_PER_PO, so items of a PO share header attrs ----------
df = (spark.range(N)
      .withColumn("po_n", F.floor(F.col("id") / ITEMS_PER_PO))
      .withColumn("item_n", F.col("id") % ITEMS_PER_PO))
po, i, ID = F.col("po_n"), F.col("item_n"), F.col("id")

# header-level attributes (same for all items of a PO)
sup_idx = F.floor(F.pow(rnd(po, "sup"), 3) * N_SUPPLIERS)          # skew: few suppliers dominate
sup_id = (2000001000 + sup_idx).cast("string")
company = pick(["Alpha Foods Pvt Ltd (C067)", "Alpha Beverages Ltd (C010)"], rnd(po, "co"))
plant = pick(["P099", "P101", "P102", "P103"], rnd(po, "plant"))
pgrp = pick(["I001", "I002", "I003"], rnd(po, "pgrp"))
order_dt = F.date_add(F.lit("2024-01-01").cast("date"), (rnd(po, "odt") * 1060).cast("int"))
order_type = pick(["Domestic Procurement (ZDOM)", "Import Procurement (ZIMP)",
                   "Standard PO (NB)"], rnd(po, "otype"))
creator = pick(["User A (USRA)", "User B (USRB)", "User C (USRC)", "User D (USRD)"], rnd(po, "cr"))

# item-level attributes
mat_id = (353000 + F.floor(rnd(ID, "mat") * N_MATERIALS)).cast("string")
mat_name = F.concat(pick(["Bearing 6208-2Z", "V-Belt B52", "Gasket Set", "Hydraulic Hose",
                          "Proximity Sensor", "Contactor 25A", "Gear Oil 5L",
                          "Filter Element", "Safety Gloves", "Pump Seal"], rnd(ID, "mn")),
                    F.lit(" "), mat_id)
q = F.ceil(rnd(ID, "q") * 500)                                      # ordered qty 1..500
price = F.round(F.lit(10) + F.pow(rnd(ID, "p"), 2) * 5000, 2)
net_val = F.round(q * price, 2)

# delivery / invoice state: 60% fully delivered, 15% partial, 25% open
s = rnd(ID, "state")
frac = F.when(s < 0.60, F.lit(1.0)).when(s < 0.75, rnd(ID, "frac")).otherwise(F.lit(0.0))
deliv_q = F.floor(q * frac)
inv_q = F.when(rnd(ID, "inv") < 0.8, deliv_q).otherwise(F.floor(deliv_q * rnd(ID, "inv2")))
open_q = q - deliv_q
open_inv_q = deliv_q - inv_q
fully_done = (deliv_q == q) & (inv_q == q)
sched_dt = F.date_add(order_dt, (7 + rnd(ID, "lead") * 60).cast("int"))
status = (F.when(deliv_q == q, "Follow-On Documents")
          .when(deliv_q > 0, "Partially Delivered")
          .otherwise(pick(["Sent", "Not Yet Sent", "Acknowledged"], rnd(ID, "st"))))
has_open = open_q > 0

cols = {
    "Purchase Order": (4500000000 + po).cast("string"),
    "Item": F.lpad(((i + 1) * 10).cast("string"), 5, "0"),
    "Material": F.concat(mat_name, F.lit(" ("), mat_id, F.lit(")")),
    "Supplier": F.concat(F.lit("Vendor "), sup_id.substr(7, 4), F.lit(" Pvt Ltd ("), sup_id, F.lit(")")),
    "Next Schedule Line Date": F.when(has_open, dt(sched_dt)),
    "Order Quantity": qty(q),
    "Quantity to be Delivered": qty(open_q),
    "Order Status": status,
    "Net Order Value": money(net_val),
    "Value to be Invoiced": money(F.round(open_inv_q * price, 2)),
    "Account Assignment Category": pick(["Cost center (K)", "Unknown ()", "Asset (A)"], rnd(po, "aac")),
    "Central Purchasing Block on Supplier": F.when(rnd(po, "blk") < 0.02, "Yes").otherwise("No"),
    "Company Code": company,
    "Created By": creator,
    "Created On": dt(order_dt),
    "Delivered Quantity": qty(deliv_q),
    "Delivered Value": money(F.round(deliv_q * price, 2)),
    "Delivery Complete": yn(deliv_q == q),
    "End of Performance Period": F.lit(None).cast("string"),
    "Expected Value": money(F.lit(0.0)),
    "Final Invoice": yn(inv_q == q),
    "Fully Delivered & Invoiced": yn(fully_done),
    "Goods Receipt": yn(rnd(ID, "gr") < 0.95),
    "Goods-Receipt-Based Invoice Verification": yn(rnd(ID, "grbiv") < 0.8),
    "Info Record Update": yn(rnd(ID, "iru") < 0.3),
    "Invoice Receipt": yn(rnd(ID, "ir") < 0.9),
    "Invoiced Quantity": qty(inv_q),
    "Invoiced Value": money(F.round(inv_q * price, 2)),
    "Item Category": F.lit("Standard ()"),
    "Item Count": F.lit(1),
    "Material Group": pick(["Spares (Y009)", "Consumables (Y010)", "Electricals (Y011)",
                            "Packaging (Y012)"], rnd(ID, "mg")),
    "Material Number": mat_id,
    "Net Order Price": money(price),
    "Next Inbound Delivery Date": F.when(has_open & (rnd(ID, "ibd") < 0.3), dt(sched_dt)),
    "Next Inbound Delivery Quantity": qty(F.when(has_open & (rnd(ID, "ibd") < 0.3), open_q).otherwise(F.lit(0))),
    "Next Order Acknowledgement Date": F.when(has_open & (rnd(ID, "ack") < 0.3), dt(sched_dt)),
    "Next Order Acknowledgement Quantity": qty(F.lit(0)),
    "Next Schedule Line Quantity": qty(F.when(has_open, open_q).otherwise(F.lit(0))),
    "Non-Valuated Goods Receipt": F.lit("No"),
    "Order Currency": F.lit("Indian Rupee (INR)"),
    "Order Date": dt(order_dt),
    "Order Type": order_type,
    "Order Unit": F.lit("Piece (PC)"),
    "Overall Limit": money(F.lit(0.0)),
    "Plant": plant,
    "Price Unit": F.lit("1 PC"),
    "Product Type Group": F.lit("Material (1)"),
    "Purchase Contract": F.when(rnd(po, "ctr") < 0.2, (4600000000 + F.floor(rnd(po, "ctrn") * 500)).cast("string")),
    "Purchase Contract Item": F.lit(0),
    "Purchase Order Item": F.concat((4500000000 + po).cast("string"), F.lit("/"),
                                    F.lpad(((i + 1) * 10).cast("string"), 5, "0")),
    "Purchase Requisition": F.when(rnd(po, "pr") < 0.7, (10000000 + po).cast("string")),
    "Purchase Requisition Item": F.lit("10"),
    "Purchasing Category": pick(["Indirect Maint & UT (MNT)", "Direct Material (DIR)",
                                 "Packaging (PKG)"], rnd(po, "pcat")),
    "Purchasing Group": pgrp,
    "Purchasing Info Record": F.lit(None).cast("string"),
    "Purchasing Organization": F.lit("I001"),
    "Purchasing Organization Name": F.lit("General Purchasing"),
    "Quantity to be Invoiced": qty(open_inv_q),
    "Request For Quotation": F.lit(None).cast("string"),
    "Request For Quotation Item": F.lit(0),
    "Requirement Tracking Number": F.lit(None).cast("string"),
    "Requisitioner": pick(["Person A (PERA)", "Person B (PERB)", "Person C (PERC)"], rnd(po, "req")),
    "Returns Item": F.when(rnd(ID, "ret") < 0.01, "Yes").otherwise("No"),
    "Service Performer": F.lit(None).cast("string"),
    "Short Text": mat_name,
    "Start of Performance Period": F.lit(None).cast("string"),
    "Storage Location": pick(["General Stores (GS01)", "Spares Store (SP01)"], rnd(ID, "sl")),
    "Supplier ID": sup_id,
    "Supplier Quotation": F.lit(None).cast("string"),
    "Supplier Quotation Item": F.lit(0),
    "Supplying Plant": F.lit(None).cast("string"),
    "Value to be Delivered": money(F.round(open_q * price, 2)),
}
out = df.select(ID, *[cols[c].alias(c) for c in COLUMNS])

# ---------- deliberate messiness for DQ checks ----------
dirty = rnd(ID, "dirty") < DIRTY_PCT
out = (out
       .withColumn("Supplier", F.when(dirty & (rnd(ID, "d1") < 0.4), None).otherwise(F.col("Supplier")))
       .withColumn("Order Date", F.when(dirty & (rnd(ID, "d2") < 0.3), "00.00.0000").otherwise(F.col("Order Date")))
       .withColumn("Net Order Value", F.when(dirty & (rnd(ID, "d3") < 0.3), "-").otherwise(F.col("Net Order Value")))
       .drop("id"))                                    # drop helper key before output
dups = out.sample(False, DIRTY_PCT / 2, SEED)          # exact duplicate rows
out = out.unionByName(dups)


output_path = os.path.join(OUT_PATH, f"dt={SNAPSHOT_DATE}")

(out.repartition(8)
    .write.mode("overwrite")
    .option("header", True)
    .option("maxRecordsPerFile", MAX_RECORDS_PER_FILE)
    .csv(output_path)
)
logger(f"Done: {output_path}")
