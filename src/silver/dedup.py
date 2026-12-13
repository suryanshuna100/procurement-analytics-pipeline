from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

ROW_NUM_COL = "_row_num"


def silver_key_columns(spec: list[tuple[str, str, str]], bronze_keys: list[str]) -> list[str]:
    """Translate bronze key names (e.g. 'ebeln') to silver names (e.g. 'po_number') using the spec."""
    rename = {bronze_col: silver_name for bronze_col, silver_name, _ in spec}
    missing = [k for k in bronze_keys if k not in rename]
    if missing:
        raise ValueError(f"Key columns {missing} are not in the silver spec")
    return [rename[k] for k in bronze_keys]


def deduplicate(df: DataFrame, keys: list[str],
                order_cols: tuple[str, ...] = ("changed_at",)) -> DataFrame:
    """Keep one row per key: the latest by order_cols; ties broken by source_file."""
    order = [F.col(c).desc_nulls_last() for c in order_cols if c in df.columns]
    order.append(F.col("source_file").desc())          # tie-breaker: deterministic result

    window = Window.partitionBy(*keys).orderBy(*order)
    return (
        df.withColumn(ROW_NUM_COL, F.row_number().over(window))
          .filter(F.col(ROW_NUM_COL) == 1)
          .drop(ROW_NUM_COL)
    )