"""Reconciliation across layers for one date.

    python -m src.recon.recon_processing --processing-date 2026-12-07
    python -m src.recon.recon_processing --processing-date 2026-12-07 --tables ekpo

Run AFTER bronze and silver for that date. Writes ops/recon_results and ops/run_log (layer = recon).
Exits with an error if any check is MISMATCH or MISSING, or a table crashed.
"""
from datetime import datetime
from uuid import uuid4

from resources.dev.config import SAP_TABLES, ops_path, recon_results_path
from resources.dev.config import processing_date as default_processing_date
from src.recon.recon_checks import day_checks, latest_runs, silver_check, write_recon_results
from utility.cli import parse_args
from utility.logging_config import logger
from utility.run_log import build_log_row, write_run_log
from utility.spark_session import spark_session

def main() -> None:
    args = parse_args("Reconcile landing, bronze, quarantine and silver",
                      default_processing_date, list(SAP_TABLES))
    check_date = args.processing_date
    tables = args.tables or list(SAP_TABLES)
    run_id = str(uuid4())
    logger.info("Recon run %s started | date=%s | tables=%s", run_id, check_date, len(tables))

    results, crashed, per_table = [], {}, {}      # per_table: table -> (started, bronze_rows, its results)
    log_ok = True
    spark = spark_session("sap_recon", use_delta=True)
    try:
        silver_runs = latest_runs(spark, "silver").cache()     # small; reused for every table

        for table in tables:
            started = datetime.now()
            try:
                rows, bronze_rows = day_checks(spark, table, check_date, silver_runs, run_id)
                rows.append(silver_check(spark, table, check_date, run_id))
                results.extend(rows)
                per_table[table] = (started, bronze_rows, rows)
                for r in rows:
                    logger.info("Recon %-6s %-27s %-8s expected=%s actual=%s | %s", table,
                                r["check_name"], r["status"], r["expected"], r["actual"], r["detail"])
            except Exception as e:
                logger.exception("Recon crashed for %s", table)
                crashed[table] = (started, str(e))

        version = write_recon_results(spark, results, recon_results_path, check_date)

        log_rows = []
        for table, (started, bronze_rows, rows) in per_table.items():
            log_rows.append(build_log_row(run_id, "recon", table, check_date, "SUCCESS",
                                          started, datetime.now(), result={
                                              "src_count": bronze_rows,
                                              "written": len(rows),                                   # checks run
                                              "live": sum(r["status"] != "MATCH" for r in rows),      # checks not matching
                                              "num_files": None,
                                              "version": version,
                                          }))
        for table, (started, err) in crashed.items():
            log_rows.append(build_log_row(run_id, "recon", table, check_date, "FAILED",
                                          started, datetime.now(), error=err))
        try:
            write_run_log(spark, log_rows, f"{ops_path}/run_log")
        except Exception:
            logger.exception("Recon run %s: could not write run log", run_id)
            log_ok = False
    finally:
        spark.stop()

    bad = [f"{r['table_name']}.{r['check_name']}={r['status']}" for r in results if r["status"] != "MATCH"]
    logger.info("Recon run %s done | checks=%s | not matching=%s | crashed=%s | run_log=%s",
                run_id, len(results), bad or "none", sorted(crashed) or "none", "ok" if log_ok else "FAILED")

    problems = []
    if bad:
        problems.append(f"{len(bad)} check(s) not matching: {bad}")
    if crashed:
        problems.append(f"{len(crashed)} table(s) crashed: {sorted(crashed)}")
    if not log_ok:
        problems.append("run log write failed")
    if problems:
        raise RuntimeError(f"Recon run {run_id}: " + "; ".join(problems))


if __name__ == "__main__":
    main()