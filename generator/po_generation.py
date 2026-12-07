"""
Synthetic SAP purchasing transactions (PySpark), written as SAP tables.

Run AFTER generate_master_data.py for the same date:
    python generate_po_tables.py --snapshot-date 2026-12-05             # full snapshot
    python generate_po_tables.py --snapshot-date 2026-12-06 --mode delta # only rows changed that day

Tables (one folder each: <landing>/<table>/dt=YYYY-MM-DD/):
  ekko  PO header           EBELN
  ekpo  PO item             EBELN + EBELP      (links to EBAN via BANFN + BNFPO)
  eket  PO schedule line    EBELN + EBELP + ETENR   EINDT = promised delivery date
  eban  Purchase requisition BANFN + BNFPO     (EBELN/EBELP filled once converted to a PO)
  ekbe  PO history          EBELN + EBELP + VGABE + GJAHR + BELNR + BUZEI
                            VGABE 1 = goods receipt (BWART 101, reversal 102 with SHKZG H)
                            VGABE 2 = invoice receipt

Same timeline logic as the original PO item monitor generator, but every value is
a pure function of (item ID, SNAPSHOT_DATE):
  * NEW_PO_PER_DAY POs per day from SIM_START, 1-6 items each.
  * Each item has a fixed delivery / invoice timeline derived only from its ID.
  * The snapshot date only decides how far along that timeline we are.
So snapshots are deterministic, cumulative and monotonic.

Each PO is raised by a department (= purchasing group, EKKO-EKGRP, copied from
the requisition). Vendors, materials, plants and prices come from the master
generator (_sim_support), so every key joins to LFA1 / MARA / T001W / T024,
apart from a small, deliberate share of orphan keys for DQ tests.

Raw SAP formats: dates YYYYMMDD ('00000000' = empty), quantities '10.000',
amounts '464.00' with the currency in WAERS, negative values with a TRAILING
minus ('464.00-'), flags 'X' or ''. CHANGED_ON is a technical column standing in
for SAP change capture (ODP / SLT); use it as the ADF watermark.
"""
import argparse
from datetime import date, datetime

from pyspark.sql import functions as F


try:
    from utility.spark_session import spark_session
    spark = spark_session("sap_po_generator", use_delta=False)
except ImportError:
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("sap_po_generator").getOrCreate()

try:
    from resources.dev.config import sap_landing_path as LANDING
except ImportError:
    LANDING = "./landing/sap"

# ---------------- config ----------------
SEED = 42
SIM_START = date(2026, 9, 1)       # keep FIXED forever; must match generate_master_data.py
MAX_ITEMS = 6                      # items per PO: 1..MAX_ITEMS

PR_PCT = 0.70                      # POs that come from a purchase requisition
PR_ONLY_PCT = 0.04                 # requisitions that never become a PO (open PR ageing)
PR_LEAD_MAX = 20                   # days between PR and PO
STUCK_PCT = 0.10                   # never delivered (becomes overdue)
SPLIT_PCT = 0.25                   # delivered in two shipments
UNDER_INVOICED_PCT = 0.20          # invoiced less than delivered
DELETED_PCT = 0.005                # items deleted a few days after creation (LOEKZ = 'L')
GR_ERROR_PCT = 0.01                # GR posted twice by mistake, then reversed with 102
FIRST_DELIVERY_MIN_DAYS, FIRST_DELIVERY_SPREAD_DAYS = 7, 45
SECOND_DELIVERY_MIN_DAYS, SECOND_DELIVERY_SPREAD_DAYS = 3, 30
INVOICE_LAG_MIN_DAYS, INVOICE_LAG_SPREAD_DAYS = 2, 28

# deliberate dirt for silver / DQ (deterministic per key)
DIRTY_PCT = 0.003                  # each dirty pattern hits about this share of its rows
DUP_PCT = 0.005                    # exact duplicate EKPO rows (re-extraction)
ORPHAN_VENDOR = "0000999999"
ORPHAN_MATERIAL = "000000000099999999"

FILES = {"ekko": 2, "ekpo": 4, "eket": 2, "eban": 2, "ekbe": 4}
# ----------------------------------------

parser = argparse.ArgumentParser()
parser.add_argument("--snapshot-date", required=True,
                    type=lambda s: datetime.strptime(s, "%Y-%m-%d").date())
parser.add_argument("--mode", choices=["full", "delta"], default="full",
                    help="full = all rows as of the date; delta = only rows whose CHANGED_ON is that date")
parser.add_argument("--new-po-per-day", type=int, default=1000,
                    help="1000 keeps Azure SQL small; raise it locally for performance tests")
parser.add_argument("--out", default=LANDING)
args = parser.parse_args()

SNAP = args.snapshot_date
NEW_PO = args.new_po_per_day
OUT = args.out.rstrip("/")
day_idx = (SNAP - SIM_START).days
if day_idx < 0:
    raise ValueError(f"SNAPSHOT_DATE {SNAP} is before SIM_START {SIM_START}")

snap = F.lit(SNAP.isoformat()).cast("date")
sim_start = F.lit(SIM_START.isoformat()).cast("date")


# ---------------- helpers ----------------
def rnd(col, salt):
    """Deterministic pseudo-random in [0,1) from a column + salt (independent of snapshot)."""
    return (F.abs(F.xxhash64(col, F.lit(f"{SEED}-{salt}"))) % 1_000_000) / 1_000_000.0


def pick(options, r):
    arr = F.array(*[F.lit(o) for o in options])
    return F.element_at(arr, (F.floor(r * len(options)) + 1).cast("int"))


def d8(c):
    return F.date_format(c, "yyyyMMdd")


def qty(c):
    return F.format_string("%.3f", c.cast("double"))


def amt(c):
    return F.format_string("%.2f", c.cast("double"))


def x(cond):
    return F.when(cond, F.lit("X")).otherwise(F.lit(""))


def upto(d):
    """The date if it has happened by the snapshot, else null (greatest() skips nulls)."""
    return F.when(d <= snap, d)


def ts(d, key, salt):
    """Deterministic 'yyyy-MM-dd HH:mm:ss' on date d."""
    secs = (8 * 3600 + rnd(key, salt) * 11 * 3600).cast("int")
    return F.format_string("%s %02d:%02d:%02d", F.date_format(d, "yyyy-MM-dd"),
                           F.floor(secs / 3600).cast("int"), F.floor((secs % 3600) / 60).cast("int"),
                           (secs % 60).cast("int"))


def write(df, table):
    if args.mode == "delta":
        df = df.filter(F.substring("CHANGED_ON", 1, 10) == F.lit(SNAP.isoformat()))
    path = f"{OUT}/{table}/dt={SNAP.isoformat()}"
    (df.repartition(FILES[table])
    #    .write.mode("overwrite").option("header", True).csv(path))
        .write.mode("overwrite").option("header", True).option("emptyValue", "").csv(path))
    print(f"{table:<5} written -> {path}")


# ---------------- master data from the master generator ----------------
depts = (spark.read.option("header", True).csv(f"{OUT}/_sim_support/departments/dt={SNAP.isoformat()}")
         .orderBy("EKGRP").collect())
cand = (spark.read.option("header", True).csv(f"{OUT}/_sim_support/po_candidates/dt={SNAP.isoformat()}")
        .select("DEPT_EKGRP", F.col("VENDOR_RANK").cast("int"), F.col("CAND_NO").cast("int"), F.col("N_CAND").cast("int"),
                "LIFNR", "LAND1", "WAERS", "ZTERM", "INCO1", F.col("FX_TO_INR").cast("double"),
                "MATNR", "WERKS", "MATKL", "MEINS", "TXZ01", F.col("NETPR_INR").cast("double"),
                F.col("PEINH").cast("int"), "EKGRP", "LGORT", F.col("PLIFZ").cast("int")))
vendors = cand.select("DEPT_EKGRP", "VENDOR_RANK", "LIFNR", "LAND1", "WAERS", "ZTERM", "INCO1", "N_CAND",
                      "FX_TO_INR").distinct()
materials = cand.select("DEPT_EKGRP", "VENDOR_RANK", "CAND_NO", "MATNR", "WERKS", "MATKL", "MEINS", "TXZ01",
                        "NETPR_INR", "PEINH", "EKGRP", "LGORT", "PLIFZ")


def dept_map(field):
    return F.create_map(*[x for d in depts for x in (F.lit(d["EKGRP"]), F.lit(d[field]))])


def pick_dept(r):
    """Department (= purchasing group) by its share of POs."""
    expr, cum = None, 0.0
    for d in depts:
        cum += float(d["PO_SHARE"])
        expr = (F.when(r < cum, F.lit(d["EKGRP"])) if expr is None
                else expr.when(r < cum, F.lit(d["EKGRP"])))
    return expr.otherwise(F.lit(depts[-1]["EKGRP"]))


N_VEND, BUYER, REQS = dept_map("N_VENDORS"), dept_map("BUYER"), dept_map("REQUISITIONERS")

# ---------------- PO headers (incl. future POs whose PR already exists) ----------------
n_hdr = (day_idx + 1 + PR_LEAD_MAX) * NEW_PO
po = F.col("po_n")
hdr = (spark.range(n_hdr).withColumnRenamed("id", "po_n")
       .withColumn("order_dt", F.date_add(sim_start, F.floor(po / NEW_PO).cast("int")))
       .withColumn("DEPT_EKGRP", pick_dept(rnd(po, "dept")))
       .withColumn("VENDOR_RANK", F.floor(F.pow(rnd(po, "sup"), 3)
                                          * F.element_at(N_VEND, F.col("DEPT_EKGRP")).cast("int")).cast("int"))  # skew
       .withColumn("n_items", (1 + F.floor(rnd(po, "ni") * MAX_ITEMS)).cast("int"))
       .withColumn("pr_only", rnd(po, "pronly") < PR_ONLY_PCT)
       .withColumn("has_pr", F.col("pr_only") | (rnd(po, "pr") < PR_PCT))
       .withColumn("badat", F.date_sub("order_dt", (1 + F.floor(rnd(po, "prl") * PR_LEAD_MAX)).cast("int")))
       .withColumn("po_exists", (F.col("order_dt") <= snap) & ~F.col("pr_only"))
       .join(F.broadcast(vendors), ["DEPT_EKGRP", "VENDOR_RANK"]))

# ---------------- items ----------------
ID = F.col("ID")
items = (hdr.crossJoin(spark.range(MAX_ITEMS).withColumnRenamed("id", "item_n"))
         .filter(F.col("item_n") < F.col("n_items"))
         .withColumn("ID", po * MAX_ITEMS + F.col("item_n"))
         .withColumn("CAND_NO", F.floor(rnd(ID, "mat") * F.col("N_CAND")).cast("int"))
         .join(F.broadcast(materials), ["DEPT_EKGRP", "VENDOR_RANK", "CAND_NO"]))

r_q = rnd(ID, "q")
q = (F.when(F.col("MEINS") == "AU", 1 + F.floor(r_q * 6))                       # services: activity units
     .when(F.col("MATKL").startswith("MRO"), 1 + F.floor(r_q * 40))              # MRO: small quantities
     .when(F.col("PEINH") == 1000, (1 + F.floor(r_q * 50)) * 1000)               # fasteners per 1,000
     .otherwise(1 + F.floor(r_q * 500)))
items = (items
         .withColumn("EBELN", (F.lit(4500000000) + po).cast("string"))
         .withColumn("EBELP", F.lpad(((F.col("item_n") + 1) * 10).cast("string"), 5, "0"))
         .withColumn("BANFN", F.lpad((F.lit(10000000) + po).cast("string"), 10, "0"))
         .withColumn("q", q.cast("long"))
         .withColumn("netpr", F.round(F.col("NETPR_INR") * (0.9 + rnd(ID, "p") * 0.2) / F.col("FX_TO_INR"), 2))
         # fixed per-item timeline (depends only on ID)
         .withColumn("stuck", rnd(ID, "stuck") < STUCK_PCT)
         .withColumn("del_flag", rnd(ID, "del") < DELETED_PCT)
         .withColumn("del_dt", F.date_add("order_dt", (1 + F.floor(rnd(ID, "deld") * 5)).cast("int")))
         .withColumn("no_supply", F.col("stuck") | F.col("del_flag"))
         .withColumn("split", (rnd(ID, "split") < SPLIT_PCT) & (F.col("q") > 1))
         .withColumn("promise", F.date_add("order_dt", F.col("PLIFZ")))
         .withColumn("d1", F.date_add("order_dt",
                     (FIRST_DELIVERY_MIN_DAYS + rnd(ID, "l1") * FIRST_DELIVERY_SPREAD_DAYS).cast("int")))
         .withColumn("d2", F.date_add("d1",
                     (SECOND_DELIVERY_MIN_DAYS + rnd(ID, "l2") * SECOND_DELIVERY_SPREAD_DAYS).cast("int")))
         .withColumn("fin_d", F.when(F.col("split"), F.col("d2")).otherwise(F.col("d1")))
         .withColumn("first_q", F.when(F.col("split"),
                     F.least(F.greatest(F.floor(F.col("q") * rnd(ID, "frac")), F.lit(1)), F.col("q") - 1)
                     ).otherwise(F.col("q")).cast("long"))
         .withColumn("second_q", F.col("q") - F.col("first_q"))
         .withColumn("lag", (INVOICE_LAG_MIN_DAYS + rnd(ID, "lag") * INVOICE_LAG_SPREAD_DAYS).cast("int"))
         .withColumn("ir1_d", F.date_add("d1", F.col("lag")))
         .withColumn("ir2_d", F.date_add("fin_d", F.col("lag")))
         .withColumn("under", rnd(ID, "inv") < UNDER_INVOICED_PCT)
         .withColumn("ir1_q", F.when(F.col("under"), F.floor(F.col("first_q") * rnd(ID, "inv2")))
                     .otherwise(F.col("first_q")).cast("long"))
         .withColumn("ir2_q", F.when(F.col("under"), F.floor(F.col("second_q") * rnd(ID, "inv2")))
                     .otherwise(F.col("second_q")).cast("long"))
         .withColumn("gr_error", rnd(ID, "grerr") < GR_ERROR_PCT))

# state as of SNAPSHOT_DATE (monotonic in snapshot date)
c = F.col
zero = F.lit(0).cast("long")
items = (items
         .withColumn("deliv_q", F.when(c("no_supply"), zero)
                     .when(snap >= c("fin_d"), c("q"))
                     .when(snap >= c("d1"), c("first_q")).otherwise(zero))
         .withColumn("inv_q",
                     F.when(~c("no_supply") & (snap >= c("ir1_d")), c("ir1_q")).otherwise(zero)
                     + F.when(~c("no_supply") & c("split") & (snap >= c("ir2_d")), c("ir2_q")).otherwise(zero))
         .withColumn("is_deleted", c("del_flag") & (snap >= c("del_dt")))
         .withColumn("deliv_complete", c("deliv_q") == c("q"))
         .withColumn("final_invoice", (c("inv_q") == c("q")) & ~c("no_supply"))
         .persist())

# ---------------- EKKO: PO header ----------------
ekko = (items.filter(c("po_exists") & (c("item_n") == 0))
        .select(
            c("EBELN"),
            F.lit("1000").alias("BUKRS"),
            F.lit("F").alias("BSTYP"),
            F.when(c("LAND1") != "IN", "ZIMP").otherwise(pick(["NB", "NB", "ZDOM"], rnd(po, "bsart"))).alias("BSART"),
            F.lit("").alias("LOEKZ"),
            d8(c("order_dt")).alias("AEDAT"),
            F.element_at(BUYER, c("DEPT_EKGRP")).alias("ERNAM"),         # buyer of the department
            F.when(rnd(po, "dlif") < DIRTY_PCT, "")
             .when(rnd(po, "orph") < DIRTY_PCT, ORPHAN_VENDOR).otherwise(c("LIFNR")).alias("LIFNR"),
            c("ZTERM"),
            F.lit("1000").alias("EKORG"),
            c("DEPT_EKGRP").alias("EKGRP"),   # purchasing group = requesting department
            c("WAERS"),
            F.format_string("%.5f", c("FX_TO_INR")).alias("WKURS"),
            F.when(rnd(po, "dbedat") < DIRTY_PCT, "00000000").otherwise(d8(c("order_dt"))).alias("BEDAT"),
            c("INCO1"),
            ts(c("order_dt"), po, "ekko").alias("CHANGED_ON"),
        ))

# ---------------- EKPO: PO item ----------------
ekpo_changed = F.greatest(c("order_dt"),
                          upto(F.when(c("deliv_complete") & ~c("no_supply"), c("fin_d"))),
                          upto(F.when(c("final_invoice"), F.when(c("split"), c("ir2_d")).otherwise(c("ir1_d")))),
                          F.when(c("is_deleted"), c("del_dt")))
netpr_txt = F.when(rnd(ID, "dneg") < DIRTY_PCT, F.concat(amt(c("netpr")), F.lit("-"))).otherwise(amt(c("netpr")))
ekpo = (items.filter(c("po_exists"))
        .select(
            c("EBELN"), c("EBELP"),
            F.when(c("is_deleted"), "L").otherwise("").alias("LOEKZ"),
            d8(c("order_dt")).alias("AEDAT"),
            c("TXZ01"),
            F.when(rnd(ID, "orphm") < DIRTY_PCT, ORPHAN_MATERIAL).otherwise(c("MATNR")).alias("MATNR"),
            c("WERKS"), c("LGORT"), c("MATKL"),
            qty(c("q")).alias("MENGE"), c("MEINS"),
            netpr_txt.alias("NETPR"),
            c("PEINH").cast("string").alias("PEINH"),
            amt(F.round(c("q") * c("netpr") / c("PEINH"), 2)).alias("NETWR"),
            F.lit("").alias("KNTTP"),
            F.lit("0").alias("PSTYP"),
            F.lit("X").alias("WEPOS"),
            x(rnd(ID, "webre") < 0.8).alias("WEBRE"),
            x(c("deliv_complete")).alias("ELIKZ"),
            x(c("final_invoice")).alias("EREKZ"),
            F.when(c("has_pr"), c("BANFN")).otherwise("").alias("BANFN"),
            F.when(c("has_pr"), c("EBELP")).otherwise("").alias("BNFPO"),
            ts(ekpo_changed, ID, "ekpo").alias("CHANGED_ON"),
        ))
dups = ekpo.filter(rnd(F.concat("EBELN", "EBELP"), "dup") < DUP_PCT)
ekpo = ekpo.unionByName(dups)

# ---------------- EKET: schedule line (promised date) ----------------
eket_changed = F.greatest(c("order_dt"),
                          upto(F.when(~c("no_supply"), c("d1"))),
                          upto(F.when(~c("no_supply") & c("split"), c("fin_d"))))
eket = (items.filter(c("po_exists"))
        .select(
            c("EBELN"), c("EBELP"), F.lit("0001").alias("ETENR"),
            d8(c("promise")).alias("EINDT"), d8(c("promise")).alias("SLFDT"),
            qty(c("q")).alias("MENGE"), qty(c("deliv_q")).alias("WEMNG"),
            ts(eket_changed, ID, "eket").alias("CHANGED_ON"),
        ))

# ---------------- EBAN: purchase requisition ----------------
converted = c("po_exists")
rejected = c("pr_only") & (rnd(po, "rej") < 0.5) & (snap >= F.date_add("badat", 45))
eban_changed = F.greatest(c("badat"),
                          F.when(converted, c("order_dt")),
                          F.when(rejected, F.date_add("badat", 45)))
eban = (items.filter(c("has_pr") & (c("badat") <= snap))
        .select(
            c("BANFN"), c("EBELP").alias("BNFPO"),
            F.lit("NB").alias("BSART"), F.lit("B").alias("BSTYP"),
            x(rejected).alias("LOEKZ"),
            F.when(converted, "B").otherwise("N").alias("STATU"),
            c("DEPT_EKGRP").alias("EKGRP"),
            F.element_at(F.split(F.element_at(REQS, c("DEPT_EKGRP")), ";"),
                         (1 + F.floor(rnd(po, "afnam")
                                      * F.size(F.split(F.element_at(REQS, c("DEPT_EKGRP")), ";")))).cast("int")
                         ).alias("AFNAM"),
            c("TXZ01"), c("MATNR"), c("WERKS"), c("LGORT"), c("MATKL"),
            F.when(rnd(ID, "dmenge") < DIRTY_PCT, qty(F.lit(0))).otherwise(qty(c("q"))).alias("MENGE"),
            c("MEINS"),
            d8(c("badat")).alias("BADAT"),
            d8(F.date_add("badat", 30)).alias("LFDAT"),
            amt(c("NETPR_INR")).alias("PREIS"),
            c("PEINH").cast("string").alias("PEINH"),
            F.lit("INR").alias("WAERS"),
            F.lit("2").alias("FRGKZ"),
            F.when(converted, c("EBELN")).otherwise("").alias("EBELN"),
            F.when(converted, c("EBELP")).otherwise("").alias("EBELP"),
            F.when(converted, d8(c("order_dt"))).otherwise("").alias("BEDAT"),
            ts(eban_changed, ID, "eban").alias("CHANGED_ON"),
        ))


# ---------------- EKBE: PO history (GR and invoice events) ----------------
def event(cond, n, vgabe, bwart, shkzg, d, q_col):
    is_gr = vgabe == "1"
    value = F.round(q_col * c("netpr") / c("PEINH"), 2)
    return (items.filter(c("po_exists") & cond & (d <= snap) & (q_col > 0))
            .select(
                c("EBELN"), c("EBELP"), F.lit("00").alias("ZEKKN"),
                F.lit(vgabe).alias("VGABE"),
                F.year(d).cast("string").alias("GJAHR"),
                (F.lit(5000000000 if is_gr else 5100000000) + ID * 8 + n).cast("string").alias("BELNR"),
                F.lit("0001").alias("BUZEI"),
                F.lit("E" if is_gr else "Q").alias("BEWTP"),
                F.lit(bwart).alias("BWART"),
                d8(d).alias("BUDAT"),
                qty(q_col).alias("MENGE"),
                amt(F.round(value * c("FX_TO_INR"), 2)).alias("DMBTR"),
                amt(value).alias("WRBTR"),
                c("WAERS"),
                F.lit(shkzg).alias("SHKZG"),
                d8(d).alias("CPUDT"),
                ts(d, ID, f"ekbe{n}").alias("CHANGED_ON"),
            ))


ok = ~c("no_supply")
ekbe = (event(ok, 1, "1", "101", "S", c("d1"), c("first_q"))
        .unionByName(event(ok & c("split"), 2, "1", "101", "S", c("fin_d"), c("second_q")))
        .unionByName(event(ok, 3, "2", "", "S", c("ir1_d"), c("ir1_q")))
        .unionByName(event(ok & c("split"), 4, "2", "", "S", c("ir2_d"), c("ir2_q")))
        # GR posted twice by mistake, then reversed two days later (net zero)
        .unionByName(event(ok & c("gr_error"), 5, "1", "101", "S", c("d1"), c("first_q")))
        .unionByName(event(ok & c("gr_error"), 6, "1", "102", "H", F.date_add("d1", 2), c("first_q"))))

# ---------------- write ----------------
print(f"Snapshot {SNAP} (day {day_idx}), mode={args.mode}, {NEW_PO} new POs/day, {len(depts)} departments")
for name, df in [("ekko", ekko), ("ekpo", ekpo), ("eket", eket), ("eban", eban), ("ekbe", ekbe)]:
    write(df, name)
items.unpersist()
