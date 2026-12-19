"""Data-quality checks. Each check is one SQL statement returning one number.

Severity:
  ERROR  the governed numbers are wrong if this fails (pipeline bug or a feed
         change our logic does not handle). Reported, not fatal: the pipeline
         carries on. `kestrel check --strict` / `kestrel run --strict` exit 1.
  WARN   a known source defect, handled, but someone should know its size.
  INFO   measured for the record; no threshold.

Stage: `silver` checks read only bronze/staging/silver/ops and run before gold
is built, so a problem is on record before it can reach a gold number; `gold`
checks run at the end. `kestrel check` runs both.

Results go to ops.dq_results so they can be queried, charted and asked about.
Thresholds are deliberately explicit: an interviewer (or an on-call engineer)
should be able to read why a check exists from this file alone.
"""
from __future__ import annotations

import datetime as dt
import operator
from dataclasses import dataclass

from .spark import table_path

OPS = {"<=": operator.le, ">=": operator.ge, "==": operator.eq, "<": operator.lt, ">": operator.gt}


@dataclass
class Check:
    name: str
    domain: str
    severity: str
    sql: str
    op: str | None = None
    threshold: float | None = None
    why: str = ""
    stage: str = "gold"


# Issues of the most recent run (pipeline_issues is append-only).
LATEST = "ops.pipeline_issues WHERE run_id = (SELECT max(run_id) FROM ops.pipeline_issues)"


def issues_of(*kinds: str, rows: bool = False) -> str:
    what = "coalesce(sum(rows_affected), 0)" if rows else "count(*)"
    return f"SELECT {what} FROM {LATEST} AND issue IN ({', '.join(repr(k) for k in kinds)})"


def quarantined_share(table: str) -> str:
    return f"SELECT coalesce(avg(CASE WHEN _dq_status = 'QUARANTINED' THEN 1.0 ELSE 0.0 END), 0) FROM {table}"


CHECKS = [
    # ================================================================ silver stage (before gold)
    # ---------------------------------------------------------------- the run itself
    Check("pipeline_step_failures", "data_health", "ERROR",
          "SELECT count(*) FROM ops.run_log WHERE run_id = (SELECT max(run_id) FROM ops.run_log) AND status = 'FAILED'",
          "==", 0, "A bronze or silver step failed and was skipped; its tables keep their previous version.",
          stage="silver"),
    # ---------------------------------------------------------------- landing and schema drift
    Check("feeds_missing_or_empty", "data_health", "WARN", issues_of("FEED_FOLDER_MISSING", "FEED_NO_FILES"),
          "==", 0, "A feed folder is missing or has no files; the feed was skipped this run.", stage="silver"),
    Check("manifest_available", "data_health", "WARN", issues_of("MANIFEST_MISSING", "MANIFEST_UNREADABLE"),
          "==", 0, "Without the manifest, missing partitions and short files cannot be detected.", stage="silver"),
    Check("type_conflict_values_rescued", "data_health", "WARN", issues_of("TYPE_CONFLICT", rows=True),
          "==", 0, "Values whose type differed between files and could not be cast without changing them "
          "(kept as text in bronze _rescued_data; NULL in silver).", stage="silver"),
    Check("columns_renamed_mapped", "data_health", "WARN", issues_of("COLUMN_RENAMED_MAPPED", "COLUMN_NAME_CASE"),
          "==", 0, "Columns arriving under a different name, shown to carry the same information and used.",
          stage="silver"),
    Check("columns_rejected", "data_health", "WARN", issues_of("COLUMN_UNEXPECTED_REJECTED"),
          "==", 0, "Columns not in the contract and not shown to be a renamed contract column: not used in silver.",
          stage="silver"),
    Check("contract_columns_missing", "data_health", "WARN",
          f"SELECT count(*) FROM {LATEST} AND issue IN ('COLUMN_MISSING', 'COLUMN_MISSING_IN_SOME_FILES') AND severity = 'WARN'",
          "==", 0, "Contract columns absent from some or all files (read as NULL).", stage="silver"),
    Check("manifest_missing_partitions", "data_health", "ERROR",
          "SELECT count(*) FROM ops.manifest_reconciliation WHERE status = 'MISSING_PARTITION'", "==", 0,
          "A partition the ingestion job says it wrote is absent from the landing zone.", stage="silver"),
    Check("manifest_unreadable_files", "data_health", "WARN",
          "SELECT count(*) FROM ops.manifest_reconciliation WHERE status = 'UNREADABLE_FILE'", "==", 0,
          "Files listed in the manifest that cannot be read. Quarantined; rows counted as missing.", stage="silver"),
    Check("manifest_rows_unaccounted", "data_health", "WARN",
          "SELECT coalesce(sum(rows_unaccounted), 0) FROM ops.manifest_reconciliation", "==", 0, stage="silver"),
    Check("erp_feeds_without_manifest", "data_health", "INFO",
          "SELECT count(DISTINCT feed) FROM ops.manifest_reconciliation WHERE status = 'NO_MANIFEST_COVERAGE'",
          stage="silver"),
    # ---------------------------------------------------------------- quarantine
    Check("pos_quarantined_share", "sales", "WARN", quarantined_share("silver.pos_sales_line"), "<=", 0.001,
          "POS lines that cannot be a governed sale (no key, time, quantity, price, outlet or SKU).", stage="silver"),
    Check("telemetry_quarantined_share", "cold_chain", "WARN", quarantined_share("silver.telemetry_reading"),
          "<=", 0.001, "Readings with no device, no readable time, or an implausible temperature.", stage="silver"),
    Check("wms_quarantined_share", "warehouse", "WARN", quarantined_share("silver.wms_scan"), "<=", 0.001,
          "Scans with no readable time, order number or event type.", stage="silver"),
    Check("orders_quarantined_share", "orders", "WARN", quarantined_share("silver.sales_order"), "<=", 0.001,
          "Orders with no readable order date.", stage="silver"),
    Check("cdc_records_rejected", "master_data", "WARN",
          "SELECT (SELECT count(*) FROM silver.erp_master_rejected) + (SELECT count(*) FROM silver.sales_order_rejected)",
          "==", 0, "ERP change records with no key, unreadable commit time or unknown operation: not applied.",
          stage="silver"),
    # ---------------------------------------------------------------- POS
    Check("pos_duplicate_rate", "sales", "WARN",
          "SELECT sum(copies_received - 1) / sum(copies_received) FROM silver.pos_sales_line", "<=", 0.05,
          "At-least-once collector (KP-3104). Handled by dedup; alarm if it grows.", stage="silver"),
    Check("pos_conflicting_duplicates", "sales", "ERROR",
          "SELECT count(*) FROM silver.pos_sales_line WHERE array_contains(_dq_issues, 'conflicting_duplicate_copies')",
          "==", 0, "Dedup keeps the first copy, which is only safe while copies are identical.", stage="silver"),
    Check("pos_late_arrival_rate", "sales", "WARN",
          "SELECT avg(CASE WHEN days_late > 0 THEN 1.0 ELSE 0.0 END) FROM silver.pos_sales_line", "<=", 0.10,
          "Lines landing after their sale date. Handled by event dating; legacy report mis-dates these.", stage="silver"),
    Check("pos_max_days_late", "sales", "WARN",
          "SELECT max(days_late) FROM silver.pos_sales_line", "<=", 7,
          "Restatement window: a week's sales can change for this many days after it closes.", stage="silver"),
    Check("pos_uom_assumed_share", "sales", "WARN",
          "SELECT avg(CASE WHEN uom_source = 'assumed_EA_missing_uom' THEN 1.0 ELSE 0.0 END) FROM silver.pos_sales_line",
          "<=", 0.0, "Lines with no unit of measure (all lines before the 2025-10-01 schema change) are assumed eaches.",
          stage="silver"),
    Check("pos_uom_unrecognised", "sales", "WARN",
          "SELECT count(*) FROM silver.pos_sales_line WHERE uom_source = 'unrecognised'", "==", 0,
          "Unit of measure not EA or CS under any known spelling; eaches cannot be computed.", stage="silver"),
    # ---------------------------------------------------------------- master data (CDC)
    Check("outlet_updates_after_delete", "master_data", "WARN",
          """SELECT count(DISTINCT o.outlet_code) FROM stg_erp_outlet_master o
             JOIN (SELECT outlet_code, min(__op_ts) d FROM stg_erp_outlet_master WHERE __op = 'D' GROUP BY 1) x
               ON x.outlet_code = o.outlet_code AND o.__op <> 'D' AND o.__op_ts > x.d""", "==", 0,
          "Outlets with ERP updates committed after their delete. Ignored (tombstone is terminal).", stage="silver"),
    Check("order_delete_before_updates", "orders", "WARN",
          """SELECT count(*) FROM (SELECT order_number,
               max(CASE WHEN __op = 'D' THEN __op_ts END) d, max(CASE WHEN __op <> 'D' THEN __op_ts END) u
             FROM stg_erp_sales_order_header GROUP BY 1) WHERE d < u""", "==", 0,
          "Order deletes stamped earlier than the order's own updates; ordered latest-wins would resurrect them.",
          stage="silver"),
    Check("cdc_late_extract_records", "master_data", "INFO",
          """SELECT count(*) FROM stg_erp_outlet_master WHERE extract_date > date_add(to_date(substr(__op_ts, 1, 10)), 1)
             AND to_date(substr(__op_ts, 1, 10)) >= DATE'2025-01-01'""", stage="silver"),
    # ---------------------------------------------------------------- telemetry
    Check("telemetry_temp_c_plausible", "cold_chain", "ERROR",
          """SELECT avg(CASE WHEN array_contains(_dq_issues, 'temp_implausible') THEN 1.0 ELSE 0.0 END)
             FROM silver.telemetry_reading WHERE NOT is_dropout""",
          "<=", 0.001, "After unit normalisation, readings outside -40..45 C indicate a unit or parsing error "
          "(those readings are quarantined).", stage="silver"),
    Check("telemetry_one_unit_per_vendor", "cold_chain", "WARN",
          "SELECT max(distinct_units) FROM silver.telemetry_unit_evidence WHERE level = 'vendor'", "<=", 1,
          "A vendor reporting more than one unit weakens vendor history as evidence for missing units.",
          stage="silver"),
    Check("telemetry_duplicate_rate", "cold_chain", "WARN",
          "SELECT sum(copies_received - 1) / sum(copies_received) FROM silver.telemetry_reading", "<=", 0.05,
          stage="silver"),
    Check("telemetry_unit_inferred_share", "cold_chain", "WARN",
          "SELECT avg(CAST(unit_was_inferred AS INT)) FROM silver.telemetry_reading WHERE NOT is_dropout", "<=", 0.0,
          "temp_unit missing or unrecognised; contract says it is always populated.", stage="silver"),
    Check("telemetry_unit_assumed_celsius", "cold_chain", "WARN",
          "SELECT count(*) FROM silver.telemetry_reading WHERE unit_basis = 'assumed_celsius' AND NOT is_dropout",
          "==", 0, "No unit, values in the ambiguous band, and no device or vendor history: Celsius assumed.",
          stage="silver"),
    Check("telemetry_unit_conflicts_with_values", "cold_chain", "WARN",
          "SELECT count(*) FROM silver.telemetry_reading WHERE array_contains(_dq_issues, 'unit_conflicts_with_values')",
          "==", 0, "Stated unit disagrees with the device-day's values (e.g. 'C' on readings around 40).",
          stage="silver"),
    Check("telemetry_firmware_with_clock_offset", "cold_chain", "WARN",
          "SELECT count(*) FROM silver.telemetry_clock_offset WHERE clock_offset_hours <> 0", "==", 0,
          "Firmware lines detected with an offset device clock; readings are corrected.", stage="silver"),
    Check("telemetry_dropout_rate", "cold_chain", "WARN",
          "SELECT avg(CAST(is_dropout AS INT)) FROM silver.telemetry_reading", "<=", 0.02, stage="silver"),
    # ================================================================ gold stage
    # ---------------------------------------------------------------- integrity of what we built
    Check("sales_line_key_unique", "sales", "ERROR",
          "SELECT count(*) - count(DISTINCT txn_id, txn_line_no) FROM gold.fct_sales_line", "==", 0,
          "Dedup must leave exactly one row per (txn_id, txn_line_no)."),
    Check("sales_pit_join_no_fanout", "sales", "ERROR",
          """SELECT (SELECT count(*) FROM gold.fct_sales_line)
                  - (SELECT count(*) FROM silver.pos_sales_line WHERE _dq_status <> 'QUARANTINED')""", "==", 0,
          "Every non-quarantined silver line appears exactly once in gold (overlapping SCD2 intervals would "
          "duplicate; a missed incremental partition would lose lines)."),
    Check("outlet_history_no_overlap", "master_data", "ERROR",
          """SELECT count(*) FROM (SELECT valid_to_ist, lead(valid_from_ist) OVER (PARTITION BY outlet_code ORDER BY version_no) nf
             FROM gold.dim_outlet_history) WHERE nf IS NOT NULL AND nf <> valid_to_ist""", "==", 0,
          "SCD2 intervals must be contiguous and non-overlapping."),
    Check("sales_unconvertible_eaches", "sales", "ERROR",
          "SELECT count(*) FROM gold.fct_sales_line WHERE eaches_conversion_source = 'unconvertible'", "==", 0,
          "Every case line must convert to eaches, via the UOM table or product master."),
    Check("sales_unknown_outlet", "sales", "ERROR",
          "SELECT count(*) FROM gold.fct_sales_line WHERE channel_basis = 'till_fallback_outlet_unknown'", "==", 0,
          "Every POS outlet must exist in the ERP outlet master."),
    Check("sales_unknown_sku", "sales", "ERROR",
          "SELECT count(*) FROM gold.fct_sales_line WHERE category IS NULL", "==", 0,
          "Every POS SKU must exist in the product master."),
    Check("reconciliation_bridge_balances", "sales", "ERROR",
          """SELECT round(sum(abs(legacy_replay_gross - duplicate_effect - coalesce(quarantine_effect, 0)
                                 - timing_effect - channel_effect - governed_gross)), 2)
             FROM gold.finance_weekly_reconciliation WHERE legacy_replay_gross IS NOT NULL AND governed_gross IS NOT NULL""", "<=", 1.0,
          "The reconciliation steps must sum exactly from legacy replay to governed."),
    Check("trips_from_all_valid_readings", "cold_chain", "ERROR",
          """SELECT (SELECT count(*) FROM silver.telemetry_reading
                     WHERE device_id IS NOT NULL AND service_date IS NOT NULL)
                  - (SELECT coalesce(sum(readings), 0) FROM gold.fct_reefer_trip)""", "==", 0,
          "Every placeable reading is counted in exactly one trip (an incremental month missed would show here)."),
    # ---------------------------------------------------------------- known source defects, sized
    Check("uom_table_missing_skus", "sales", "WARN",
          "SELECT count(*) FROM gold.dim_product WHERE missing_from_uom_table", "==", 0,
          "SKUs absent from uom_conversion; eaches fall back to product master case_pack."),
    Check("outlet_channel_churn_share", "master_data", "WARN",
          "SELECT count(DISTINCT outlet_code) / (SELECT count(*) FROM gold.dim_outlet) FROM gold.outlet_channel_change", "<=", 0.20,
          "Share of outlets reclassified in the period. High churn moves channel totals; confirm with Sales Ops."),
    Check("partner_api_gross_uplift", "orders", "WARN",
          "SELECT max(estimated_gross_uplift_factor) FROM gold.order_source_profile", "<=", 1.02,
          "PARTNER_API order value vs other sources (open Finance ticket). Comparable value divides this out."),
    Check("trips_low_coverage_share", "cold_chain", "WARN",
          "SELECT avg(CASE WHEN has_adequate_coverage THEN 0.0 ELSE 1.0 END) FROM gold.fct_reefer_trip", "<=", 0.01,
          "Trips with fewer than 6 valid readings cannot evidence a sustained excursion."),
    Check("wms_cycle_stitch_coverage", "warehouse", "WARN",
          "SELECT avg(CAST(is_plausible_cycle AS INT)) FROM gold.fct_order_cycle", ">=", 0.5,
          "Share of order-warehouse scan groups yielding a plausible dock-to-dispatch cycle."),
    Check("wms_scan_matches_order_warehouse", "warehouse", "WARN",
          "SELECT avg(CAST(matches_erp_order_warehouse AS INT)) FROM gold.fct_order_cycle", ">=", 0.9,
          "WMS scans should occur at the warehouse the ERP order is assigned to."),
    Check("erp_order_dispatch_recorded", "service", "WARN",
          "SELECT avg(CAST(has_dispatch_recorded AS INT)) FROM gold.fct_order", ">=", 0.9,
          "Orders whose ERP lifecycle reaches DISPATCHED. Low values limit the service-level KPI."),
    Check("feed_volume_gaps", "data_health", "WARN",
          "SELECT count(*) FROM ops.data_gaps WHERE detected_by = 'volume_vs_trailing_28d_median'", "==", 0,
          "Days where a feed, gateway or warehouse delivered no or unusually little data (KP-3172)."),
]


SCHEMA = ("check_name string, domain string, severity string, stage string, status string, observed double, "
          "operator string, threshold double, why string, check_sql string, error string, run_at timestamp_ntz, "
          "run_id string")


def run(spark, log=print, stage: str | None = None, run_id: str | None = None, replace: bool = True) -> list[str]:
    """Evaluate checks (all, or one stage). Writes ops.dq_results (latest results:
    the stage's rows are replaced, others kept) and appends ops.dq_results_history.
    Returns the names of failed ERROR-severity checks. Never raises."""
    from .spark import register_tables, table_exists
    run_ts = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    rows, failed_errors = [], []
    for c in CHECKS:
        if stage and c.stage != stage:
            continue
        try:
            v = spark.sql(c.sql).collect()[0][0]
            observed = float(v) if v is not None else None
            if c.op is None:
                status = "INFO"
            elif observed is None:
                status = "FAIL"
            else:
                status = "PASS" if OPS[c.op](observed, c.threshold) else "FAIL"
            err = None
        except Exception as e:  # noqa: BLE001
            observed, status, err = None, "ERROR_RUNNING", str(e)[:300]
        if status in ("FAIL", "ERROR_RUNNING") and c.severity == "ERROR":
            failed_errors.append(c.name)
        rows.append((c.name, c.domain, c.severity, c.stage, status, observed, c.op,
                     None if c.threshold is None else float(c.threshold), c.why, c.sql, err, run_ts, run_id))
        flag = {"PASS": "ok  ", "FAIL": "FAIL", "INFO": "info"}.get(status, "ERR ")
        obs = "null" if observed is None else f"{observed:,.4f}".rstrip("0").rstrip(".")
        rule = f"{c.op} {c.threshold:g}" if c.op else ""
        log(f"  {flag} {c.severity:<5} {c.name:<40} {obs:>14} {rule}")
    new = spark.createDataFrame(rows, SCHEMA)
    path = table_path("ops", "dq_results")
    keep = None
    if stage and not replace and table_exists("ops", "dq_results"):
        old = spark.read.format("delta").load(path)
        if "stage" in old.columns and "run_id" in old.columns:
            keep = old.where(f"stage <> '{stage}'").localCheckpoint()
    out = new if keep is None else keep.unionByName(new)
    out.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
    new.write.format("delta").mode("append").option("mergeSchema", "true").save(table_path("ops", "dq_results_history"))
    register_tables(spark)
    if failed_errors:
        log(f"  {len(failed_errors)} ERROR-severity check(s) failed: {', '.join(failed_errors)} "
            f"(reported; the pipeline carries on)")
    return failed_errors
