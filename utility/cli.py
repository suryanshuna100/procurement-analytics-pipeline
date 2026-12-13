"""Command-line helpers shared by the bronze and silver scripts."""
import argparse
from datetime import datetime


def valid_date(value: str) -> str:
    """Accept only YYYY-MM-DD so a bad value never reaches a path or replaceWhere."""
    try:
        return datetime.strptime(value, "%Y-%m-%d").strftime("%Y-%m-%d")
    except ValueError:
        raise argparse.ArgumentTypeError(f"Invalid date '{value}', expected YYYY-MM-DD")


def parse_args(description: str, default_date: str, table_names: list[str]) -> argparse.Namespace:
    """--processing-date (default: today) and --tables (default: all)."""
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--processing-date", type=valid_date, default=default_date,
                        help="Snapshot date to process, YYYY-MM-DD")
    parser.add_argument("--tables", nargs="+", choices=table_names,
                        help="Tables to process (default: all)")
    return parser.parse_args()