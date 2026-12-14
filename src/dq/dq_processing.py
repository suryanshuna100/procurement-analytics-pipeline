"""DQ layer: run every rule in resources/dev/dq_rules.py against current silver.

    python -m src.dq.dq_processing --processing-date 2026-12-07
    python -m src.dq.dq_processing --processing-date 2026-12-07 --tables ekko

Run AFTER silver for the same date. Writes ops/dq_results and ops/run_log (layer = dq).
Exits with an error if a rule crashed or an 'error' rule FAILED.
"""
from datetime import datetime
from uuid import uuid4

from resources.dev.config import SAP_TABLES, dq_results_path, ops_path
from resources.dev.config import processing_date as default_processing_date
from resources.dev.dq_rules import DQ_RULES
from resources.dev.silver_config import SILVER_SPECS
from src.dq.dq_checks import evaluate_rule, write_dq_results
from src.silver.dedup import silver_key_columns
from src.silver.keys import bronze_keys
from utility.cli import parse_args
from utility.logging_config import logger
from utility.run_log import build_log_row, write_run_log
from utility.spark_session import spark_session


def key_columns(table: str) -> list[str]:
    """Silver key names of a table, e.g. ekpo -> ['po_number', 'po_item']."""
    return silver_key_columns(SILVER_SPECS[table], bronze_keys(table)[1])


def table_summary(results: list[dict], version: int | None) -> dict:
    """One table's DQ results, shaped like the dict build_log_row expects."""
    return {
        "src_count": max(r["rows_checked"] for r in results),          # rows in the table
        "written": len(results),                                        # rules run
        "live": sum(r["status"] != "PASS" for r in results),            # rules not passing
        "num_files": None,
        "version": version,                                             # dq_results version
    }


def main() -> None:
    args = parse_args("Run data quality rules on silver", default_processing_date, list(SAP_TABLES))
    check_date = args.processing_date
    rules = [r for r in DQ_RULES if not args.tables or r["table"] in args.tables]
    run_id = str(uuid4())
    logger.info("DQ run %s started | date=%s | rules=%s", run_id, check_date, len(rules))

    results, crashed = [], {}                 # crashed: rule_id -> (table, error)
    started = {}                              # table -> first start time
    log_ok = True
    spark = spark_session("sap_dq", use_delta=True)
    try:
        # 1. Run every rule; one crash must not stop the others
        for rule in rules:
            started.setdefault(rule["table"], datetime.now())
            try:
                r = evaluate_rule(spark, rule, key_columns(rule["table"]), run_id, check_date)
                results.append(r)
                logger.info("DQ %-22s %s | failed %s / %s = %.2f%% (limit %.2f%%)",
                            r["rule_id"], r["status"], r["rows_failed"], r["rows_checked"],
                            r["failed_pct"], r["threshold_pct"])
            except Exception as e:
                logger.exception("DQ rule %s crashed", rule["rule_id"])
                crashed[rule["rule_id"]] = (rule["table"], str(e))

        # 2. Write results (one commit, replaces this date)
        version = write_dq_results(spark, results, dq_results_path, check_date)

        # 3. Run log: one row per table checked
        log_rows = []
        for table in started:
            table_results = [r for r in results if r["table_name"] == table]
            table_errors = [f"{rid}: {err}" for rid, (t, err) in crashed.items() if t == table]
            if table_errors:
                log_rows.append(build_log_row(run_id, "dq", table, check_date, "FAILED",
                                              started[table], datetime.now(),
                                              error="; ".join(table_errors)))
            else:
                log_rows.append(build_log_row(run_id, "dq", table, check_date, "SUCCESS",
                                              started[table], datetime.now(),
                                              result=table_summary(table_results, version)))
        try:
            write_run_log(spark, log_rows, f"{ops_path}/run_log")
        except Exception:
            logger.exception("DQ run %s: could not write run log", run_id)
            log_ok = False
    finally:
        spark.stop()

    # 4. Decide the exit: data problems that matter, or pipeline problems
    failed_rules = [r["rule_id"] for r in results if r["status"] == "FAIL"]
    warned_rules = [r["rule_id"] for r in results if r["status"] == "WARN"]
    logger.info("DQ run %s done | rules=%s | FAIL=%s | WARN=%s | crashed=%s | run_log=%s",
                run_id, len(results), failed_rules or "none", warned_rules or "none",
                sorted(crashed) or "none", "ok" if log_ok else "FAILED")

    problems = []
    if crashed:
        problems.append(f"{len(crashed)} rule(s) crashed: {sorted(crashed)}")
    if failed_rules:
        problems.append(f"{len(failed_rules)} error rule(s) FAILED: {failed_rules}")
    if not log_ok:
        problems.append("run log write failed")
    if problems:
        raise RuntimeError(f"DQ run {run_id}: " + "; ".join(problems))


if __name__ == "__main__":
    main()