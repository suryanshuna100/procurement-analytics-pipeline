from pyspark.sql import functions as F
from pyspark.sql import Column

SAP_DATE_FORMAT = "yyyyMMdd"
SAP_EMPTY_DATE = "00000000"
SAP_TIMESTAMP_FORMAT = "yyyy-MM-dd HH:mm:ss"
SAP_TIMESTAMP_FORMAT_EMPTY_DATE = "0000-00-00 00:00:00"
SAP_TRUE_FLAG = "X"
SAP_INVERTED_DATE_BASE = 99999999


def parse_sap_date(col : Column) -> Column:
    """SAP date text (YYYYMMDD) -> date. '00000000', blank, null or invalid -> null."""
    s = F.trim(col)
    return(
        F.when(s.isNull() | (s == "") | (s == SAP_EMPTY_DATE), F.lit(None).cast("date")) 
        .otherwise(F.try_to_timestamp(s, F.lit(SAP_DATE_FORMAT)).cast("date"))

    )



def parse_sap_flag(col: Column) -> Column:
    """SAP flag -> boolean. 'X' -> true; blank, null or anything else -> false."""
    return F.when(F.upper(F.trim(col))== SAP_TRUE_FLAG, F.lit(True)).otherwise(F.lit(False))


def parse_sap_amount(col:Column, precision:int = 18, scale: int = 3) ->Column:
    """SAP number text -> decimal. Handles a trailing minus ('150.00-').
    Blank, null or not a number -> null."""
    decimal_type = f"decimal({precision},{scale})"
    s = F.trim(col)

    normalized = (F.when(s.endswith("-"), F.concat(F.lit("-"), F.regexp_replace(s, "-$", "")))).otherwise(s)

    return(
        F.when(s.isNull()| (s =="") , F.lit(None).cast(decimal_type))
        .otherwise(normalized.try_cast(decimal_type))
    )



def strip_leading_zeros(col: Column) -> Column:
    """'000000000050000110' -> '50000110'. All zeros keep one ('0000' -> '0').
    For DISPLAY columns only: keep the original value for joins."""
    return F.regexp_replace(F.trim(col), r"^0+(?!$)", "")


def parse_timestamp(col: Column) -> Column:
    """Timestamp text 'yyyy-MM-dd HH:mm:ss' -> timestamp. Blank, null or invalid -> null."""
    s = F.trim(col)
    return(
        F.when(s.isNull() | (s == "") | (s == SAP_TIMESTAMP_FORMAT_EMPTY_DATE), F.lit(None).cast("timestamp")) 
        .otherwise(F.try_to_timestamp(s, F.lit(SAP_TIMESTAMP_FORMAT)))
    )

    pass




def parse_sap_inverted_date(col: Column) -> Column:
    """SAP inverted date (99999999 - YYYYMMDD, used in TCURR.GDATU) -> date.
    Blank, null or invalid -> null."""
    s = F.trim(col)
    real_date_text = F.lpad(
        (F.lit(SAP_INVERTED_DATE_BASE) - s.try_cast("long")).cast("string"), 8, "0"
    )
    return parse_sap_date(real_date_text)