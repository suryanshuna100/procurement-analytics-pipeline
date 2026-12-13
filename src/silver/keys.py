from resources.dev.config import SAP_TABLES

def bronze_keys(table: str) -> tuple[list[str], list[str]]:
    """(required key columns, all key columns) for a table, as lowercase bronze names."""
    cfg = SAP_TABLES[table]
    optional = set(cfg.get("optional_keys", []))
    all_keys = [k.lower() for k in cfg["keys"]]
    required = [k.lower() for k in cfg["keys"] if k not in optional]
    return required, all_keys

