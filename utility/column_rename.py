import re

def rename_columns(df):

    renamed_cols = [
        re.sub(r'[^a-zA-Z0-9]+', '_', col.strip()).strip('_').lower()
        # print(re.sub(r'[^a-zA-Z0-9]+', '_', "PO Order"))          # PO_Order
        # print(re.sub(r'[^a-zA-Z0-9]+', '_', "PO Order").lower())  # po_order
        for col in df.columns
    ]

    # Check for duplicate column names after renaming
    if len(set(renamed_cols)) != len(renamed_cols):
        duplicate_cols = [
            col for col in set(renamed_cols)
            if renamed_cols.count(col) > 1
        ]
        raise ValueError(
            f"Duplicate column names found after renaming: {duplicate_cols}"
        )

    # Rename columns
    for old_col, new_col in zip(df.columns, renamed_cols):
        df = df.withColumnRenamed(old_col, new_col)

    return df 