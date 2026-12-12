from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from utility.sap_parsing import (
    parse_sap_date, parse_sap_amount, parse_sap_flag, parse_timestamp, strip_leading_zeros, parse_sap_inverted_date
)
from resources.dev.silver_config import SILVER_PASSTHROUGH

# Parser name (used in silver_config) -> function that takes one column
PARSERS = {
    "string": F.trim,
    "date": parse_sap_date,
    "timestamp": parse_timestamp,
    "flag": parse_sap_flag,
    "quantity": lambda c: parse_sap_amount(c, precision=18, scale=3),
    "money": lambda c: parse_sap_amount(c, precision=18, scale=2),
    "rate": lambda c: parse_sap_amount(c, precision=18, scale=6),  #exchange rate
    "inverted_date": parse_sap_inverted_date,
}


def apply_silver_spec(df: DataFrame, spec: list[tuple[str, str, str]]) -> DataFrame:
    """Parse and rename bronze columns according to spec; add derived silver columns."""
    cols = []
    for bronze_col, silver_name, parser in spec:
        if parser not in PARSERS:
            raise ValueError(
                f"Unknown parser '{parser}' for column '{bronze_col}'. "
                f"Known parsers: {sorted(PARSERS)}"
            )
        cols.append(PARSERS[parser](F.col(bronze_col)).alias(silver_name))

    bronze_cols = {b for b, _, _ in spec}
    if "matnr" in bronze_cols:
        cols.append(strip_leading_zeros(F.col("matnr")).alias("material_id_display"))
    if "loekz" in bronze_cols:
        cols.append(
        F.coalesce(F.upper(F.trim(F.col("loekz"))), F.lit("")).isin("L", "X").alias("is_deleted")
    )

    cols.extend(F.col(c) for c in SILVER_PASSTHROUGH)
    return df.select(*cols)