from pyspark.sql import functions as F
from pyspark.sql import Column

SAP_DATE_FORMAT = "yyyyMMdd"
SAP_EMPTY_DATE = "00000000"

def parse_sap_date(col : Column) -> Column:
    s = F.trim(col)
    """SAP date text (YYYYMMDD) -> date. '00000000', blank, null or invalid -> null."""
    return(
        F.when(s.isNull() | (s == "") | (s == SAP_EMPTY_DATE), F.lit(None).cast("date")) 
        .otherwise(F.try_to_timestamp(s, F.lit(SAP_DATE_FORMAT)).cast("date"))

    )

SAP_TRUE_FLAG = "X"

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
