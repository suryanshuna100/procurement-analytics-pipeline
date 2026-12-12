# Silver specs: one entry per SAP table.
# Each column: (bronze column, silver name, parser)
# Parsers live in src/silver/transform.py:
#   string    -> trimmed text (keys keep their leading zeros)
#   date      -> SAP date YYYYMMDD; 00000000 / blank -> null
#   timestamp -> 'yyyy-MM-dd HH:mm:ss'
#   flag      -> 'X' = true, blank = false
#   quantity  -> decimal(18,3)
#   money     -> decimal(18,2)
#   rate      -> decimal(18,6), for exchange rates
#
# Derived columns added automatically by apply_silver_spec:
#   material_id_display -> when the table has matnr
#   is_deleted          -> when the table has loekz
#   inverted_date -> SAP inverted date (99999999 - YYYYMMDD)

SILVER_SPECS = {
    # ======================= Org structure =======================
    "t001": [   # company codes
        ("bukrs", "company_code", "string"),
        ("butxt", "company_name", "string"),
        ("land1", "country",      "string"),
        ("waers", "currency",     "string"),
    ],
    "t001k": [  # valuation area -> company code
        ("bwkey", "valuation_area", "string"),
        ("bukrs", "company_code",   "string"),
    ],
    "t001w": [  # plants
        ("werks",             "plant_id",         "string"),
        ("name1",             "plant_name",       "string"),
        ("bwkey",             "valuation_area",   "string"),
        ("ekorg",             "purchasing_org",   "string"),
        ("stras",             "street",           "string"),
        ("pstlz",             "postal_code",      "string"),
        ("ort01",             "city",             "string"),
        ("regio",             "region",           "string"),
        ("land1",             "country",          "string"),
        ("fabkl",             "factory_calendar", "string"),
        ("zz_plant_category", "plant_category",   "string"),
        ("zz_gstin",          "gstin",            "string"),
        ("zz_active",         "is_active",        "flag"),
    ],
    "t024": [   # purchasing groups (buyer teams)
        ("ekgrp",         "purchasing_group",      "string"),
        ("eknam",         "purchasing_group_name", "string"),
        ("ektel",         "phone",                 "string"),
        ("zz_buyer_name", "buyer_name",            "string"),
    ],
    "tcurr": [  # exchange rates
        ("kurst",      "rate_type",     "string"),     # e.g. M = standard rate
        ("fcurr",      "from_currency", "string"),
        ("tcurr",      "to_currency",   "string"),
        ("gdatu",      "valid_from",    "inverted_date"), # confirmed: inverted (79739898 = 2026-01-01)
        ("ukurs",      "exchange_rate", "rate"),       # can be negative in SAP (indirect quotation)
        ("ffact",      "from_factor",   "quantity"),
        ("tfact",      "to_factor",     "quantity"),
        ("changed_on", "changed_at",    "timestamp"),
    ],

    # ======================= Material =======================
    "mara": [   # material master (general data)
        ("matnr",        "material_id",              "string"),
        ("ersda",        "created_date",             "date"),
        ("ernam",        "created_by",               "string"),
        ("laeda",        "last_changed_date",        "date"),
        ("lvorm",        "deletion_flag",            "flag"),    # material flagged for deletion
        ("mtart",        "material_type",            "string"),  # ROH raw, HALB semi-finished, ...
        ("mbrsh",        "industry_sector",          "string"),
        ("matkl",        "material_group",           "string"),
        ("bismt",        "old_material_number",      "string"),
        ("meins",        "base_unit",                "string"),
        ("bstme",        "order_unit",               "string"),
        ("brgew",        "gross_weight",             "quantity"),
        ("ntgew",        "net_weight",               "quantity"),
        ("gewei",        "weight_unit",              "string"),
        ("mfrpn",        "manufacturer_part_number", "string"),
        ("zz_hsn_code",  "hsn_code",                 "string"),  # India GST classification
        ("zz_hazardous", "is_hazardous",             "flag"),
        ("xchpf",        "is_batch_managed",         "flag"),
        ("changed_on",   "changed_at",               "timestamp"),
    ],
    "makt": [   # material descriptions (one per language)
        ("matnr", "material_id",          "string"),
        ("spras", "language",             "string"),
        ("maktx", "material_description", "string"),
    ],
    "marc": [   # material x plant
        ("matnr", "material_id",           "string"),
        ("werks", "plant_id",              "string"),
        ("beskz", "procurement_type",      "string"),    # F external, E in-house, X both
        ("sobsl", "special_procurement",   "string"),
        ("dismm", "mrp_type",              "string"),
        ("dispo", "mrp_controller",        "string"),
        ("ekgrp", "purchasing_group",      "string"),
        ("plifz", "planned_delivery_days", "quantity"),  # compare with actual lead time
        ("webaz", "gr_processing_days",    "quantity"),
        ("minbe", "reorder_point",         "quantity"),
        ("eisbe", "safety_stock",          "quantity"),
        ("bstmi", "min_lot_size",          "quantity"),
        ("maabc", "abc_indicator",         "string"),
        ("kordb", "source_list_required",  "flag"),
        ("lvorm", "deletion_flag",         "flag"),
    ],
    "mbew": [   # material valuation (prices)
        ("matnr", "material_id",      "string"),
        ("bwkey", "valuation_area",   "string"),
        ("bwtar", "valuation_type",   "string"),    # often empty: null-safe join (<=>) in silver
        ("bklas", "valuation_class",  "string"),
        ("vprsv", "price_control",    "string"),    # S standard, V moving average
        ("stprs", "standard_price",   "money"),     # PPV = PO price - standard price
        ("verpr", "moving_avg_price", "money"),
        ("peinh", "price_unit",       "quantity"),
    ],

    # ======================= Vendor =======================
    "lfa1": [   # vendor master (general data)
        ("lifnr",             "vendor_id",                "string"),
        ("land1",             "country",                  "string"),
        ("name1",             "vendor_name",              "string"),
        ("ort01",             "city",                     "string"),
        ("pstlz",             "postal_code",              "string"),
        ("regio",             "region",                   "string"),
        ("stras",             "street",                   "string"),
        ("stcd3",             "tax_number",               "string"),   # GSTIN
        ("ktokk",             "account_group",            "string"),   # ZDOM, ZIMP, ZSRV
        ("erdat",             "created_date",             "date"),
        ("ernam",             "created_by",               "string"),
        ("sperm",             "purchasing_block",         "flag"),
        ("sperr",             "posting_block",            "flag"),
        ("loevm",             "deletion_flag",            "flag"),
        ("zz_category",       "vendor_category",          "string"),
        ("zz_risk_rating",    "risk_rating",              "string"),
        ("zz_msme",           "is_msme",                  "flag"),
        ("zz_msme_cat",       "msme_category",            "string"),
        ("zz_preferred",      "is_preferred",             "flag"),
        ("zz_supplied_matkl", "supplied_material_groups", "string"),   # ';'-separated list
        ("changed_on",        "changed_at",               "timestamp"),
    ],
    "lfm1": [   # vendor x purchasing org
        ("lifnr",      "vendor_id",      "string"),
        ("ekorg",      "purchasing_org", "string"),
        ("waers",      "order_currency", "string"),
        ("zterm",      "payment_terms",  "string"),
        ("inco1",      "incoterms",      "string"),
        ("erdat",      "created_date",   "date"),
        ("changed_on", "changed_at",     "timestamp"),
    ],
    "lfbk": [   # vendor bank accounts
        ("lifnr",        "vendor_id",    "string"),
        ("banks",        "bank_country", "string"),
        ("bankl",        "bank_key",     "string"),
        ("bankn",        "bank_account", "string"),   # SENSITIVE: mask before gold (last 4 digits only)
        ("zz_bank_name", "bank_name",    "string"),
        ("changed_on",   "changed_at",   "timestamp"),
    ],

    # ======================= Change documents =======================
    "cdhdr": [  # change document header
        ("changenr",   "change_number",    "string"),
        ("objectclas", "object_class",     "string"),   # KRED = vendor
        ("objectid",   "object_id",        "string"),   # for KRED: the vendor number
        ("username",   "changed_by",       "string"),
        ("udate",      "change_date",      "date"),
        ("utime",      "change_time",      "string"),   # HHMMSS, kept as text
        ("tcode",      "transaction_code", "string"),
        ("changed_on", "changed_at",       "timestamp"),
    ],
    "cdpos": [  # change document items (one per changed field)
        ("changenr",   "change_number",    "string"),
        ("objectclas", "object_class",     "string"),
        ("objectid",   "object_id",        "string"),
        ("tabname",    "table_name",       "string"),   # LFA1, LFM1, LFBK
        ("fname",      "field_name",       "string"),
        ("chngind",    "change_indicator", "string"),   # U update, I insert, D delete
        ("value_old",  "old_value",        "string"),
        ("value_new",  "new_value",        "string"),
        ("changed_on", "changed_at",       "timestamp"),
    ],

    # ======================= Purchasing =======================
    "eban": [   # purchase requisitions
        ("banfn",      "pr_number",          "string"),
        ("bnfpo",      "pr_item",            "string"),
        ("bsart",      "pr_type",            "string"),
        ("bstyp",      "document_category",  "string"),
        ("loekz",      "deletion_indicator", "string"), # deleted = 'X' (EKKO/EKPO use 'L')
        ("statu",      "processing_status",  "string"),   # e.g. B = PO created
        ("ekgrp",      "purchasing_group",   "string"),
        ("afnam",      "requisitioner",      "string"),
        ("txz01",      "item_text",          "string"),
        ("matnr",      "material_id",        "string"),
        ("werks",      "plant_id",           "string"),
        ("lgort",      "storage_location",   "string"),
        ("matkl",      "material_group",     "string"),
        ("menge",      "requested_quantity", "quantity"),
        ("meins",      "unit",               "string"),
        ("badat",      "requested_date",     "date"),     # requisition date
        ("lfdat",      "delivery_date",      "date"),     # date the goods are needed
        ("preis",      "valuation_price",    "money"),
        ("peinh",      "price_unit",         "quantity"),
        ("waers",      "currency",           "string"),
        ("frgkz",      "release_indicator",  "string"),
        ("ebeln",      "po_number",          "string"),   # filled once converted to a PO
        ("ebelp",      "po_item",            "string"),
        ("bedat",      "po_date",            "date"),
        ("changed_on", "changed_at",         "timestamp"),
    ],
    "ekko": [   # PO header: one row per purchase order
        ("ebeln",      "po_number",          "string"),
        ("bukrs",      "company_code",       "string"),
        ("bstyp",      "document_category",  "string"),   # F = purchase order
        ("bsart",      "po_type",            "string"),   # e.g. NB = standard PO
        ("loekz",      "deletion_indicator", "string"),
        ("aedat",      "po_created_date",    "date"),     # EKKO: creation date (EKPO: change date)
        ("ernam",      "created_by",         "string"),
        ("lifnr",      "vendor_id",          "string"),
        ("zterm",      "payment_terms",      "string"),
        ("ekorg",      "purchasing_org",     "string"),
        ("ekgrp",      "purchasing_group",   "string"),
        ("waers",      "currency",           "string"),
        ("wkurs",      "exchange_rate",      "rate"),
        ("bedat",      "po_date",            "date"),     # document date: the business date of the PO
        ("inco1",      "incoterms",          "string"),
        ("changed_on", "changed_at",         "timestamp"),
    ],
    "ekpo": [   # PO items: one row per item
        ("ebeln",      "po_number",              "string"),
        ("ebelp",      "po_item",                "string"),
        ("loekz",      "deletion_indicator",     "string"),   # '' active, 'L' deleted, 'S' blocked
        ("aedat",      "item_changed_date",      "date"),
        ("txz01",      "item_text",              "string"),
        ("matnr",      "material_id",            "string"),
        ("werks",      "plant_id",               "string"),
        ("lgort",      "storage_location",       "string"),
        ("matkl",      "material_group",         "string"),
        ("menge",      "order_quantity",         "quantity"),
        ("meins",      "order_unit",             "string"),
        ("netpr",      "net_price",              "money"),
        ("peinh",      "price_unit",             "quantity"),
        ("netwr",      "net_value",              "money"),
        ("knttp",      "account_assignment",     "string"),
        ("pstyp",      "item_category",          "string"),
        ("wepos",      "goods_receipt_expected", "flag"),
        ("webre",      "gr_based_invoice",       "flag"),
        ("elikz",      "delivery_completed",     "flag"),
        ("erekz",      "final_invoice",          "flag"),
        ("banfn",      "pr_number",              "string"),
        ("bnfpo",      "pr_item",                "string"),
        ("changed_on", "changed_at",             "timestamp"),
    ],
    "eket": [   # PO schedule lines: when and how much is due
        ("ebeln",      "po_number",                 "string"),
        ("ebelp",      "po_item",                   "string"),
        ("etenr",      "schedule_line",             "string"),
        ("eindt",      "delivery_date",             "date"),       # agreed delivery date
        ("slfdt",      "statistical_delivery_date", "date"),       # original date, for on-time KPIs
        ("menge",      "scheduled_quantity",        "quantity"),
        ("wemng",      "received_quantity",         "quantity"),   # grows as goods arrive
        ("changed_on", "changed_at",                "timestamp"),
    ],
    "ekbe": [   # PO history: goods receipts and invoices
        ("ebeln",      "po_number",              "string"),
        ("ebelp",      "po_item",                "string"),
        ("zekkn",      "account_assignment_seq", "string"),
        ("vgabe",      "transaction_type",       "string"),   # 1 = goods receipt, 2 = invoice
        ("gjahr",      "fiscal_year",            "string"),
        ("belnr",      "document_number",        "string"),
        ("buzei",      "document_item",          "string"),
        ("bewtp",      "history_category",       "string"),   # E = goods receipt, Q = invoice
        ("bwart",      "movement_type",          "string"),   # 101 receipt, 102 reversal
        ("budat",      "posting_date",           "date"),
        ("menge",      "quantity",               "quantity"),
        ("dmbtr",      "amount_local",           "money"),    # in company currency
        ("wrbtr",      "amount_document",        "money"),    # in PO currency
        ("waers",      "currency",               "string"),
        ("shkzg",      "debit_credit",           "string"),   # S = debit, H = credit (reversal)
        ("cpudt",      "entry_date",             "date"),
        ("changed_on", "changed_at",             "timestamp"),
    ],
}

# Audit columns from bronze that pass through unchanged
SILVER_PASSTHROUGH = ["snapshot_date", "source_file", "run_id"]