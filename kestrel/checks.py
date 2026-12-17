"""Data-quality checks. Each check is one SQL statement returning one number.

Severity:
  ERROR  the governed numbers are wrong if this fails (pipeline bug or a feed
         change our logic does not handle). `kestrel check --strict` exits 1.
  WARN   a known source defect, handled, but someone should know its size.
  INFO   measured for the record; no threshold.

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


CHECKS = [
    # ---------------------------------------------------------------- integrity of what we built
    Check("sales_line_key_unique", "sales", "ERROR",
          "SELECT count(*) - count(DISTINCT txn_id, txn_line_no) FROM gold.fct_sales_line", "==", 0,
          "Dedup must leave exactly one row per (txn_id, txn_line_no)."),
    Check("sales_pit_join_no_fanout", "sales", "ERROR",
          "SELECT (SELECT count(*) FROM gold.fct_sales_line) - (SELECT count(*) FROM silver.pos_sales_line)", "==", 0,
          "Point-in-time outlet join must not duplicate lines (overlapping SCD2 intervals would)."),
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
          """SELECT round(sum(abs(legacy_replay_gross - duplicate_effect - timing_effect - channel_effect - governed_gross)), 2)
             FROM gold.finance_weekly_reconciliation WHERE legacy_replay_gross IS NOT NULL AND governed_gross IS NOT NULL""", "<=", 1.0,
          "The reconciliation steps must sum exactly from legacy replay to governed."),
    Check("telemetry_one_unit_per_vendor", "cold_chain", "ERROR",
          "SELECT max(distinct_units_seen) FROM silver.telemetry_vendor_unit", "==", 1,
          "Null temp_unit is inferred from the vendor; valid only while each vendor reports a single unit."),
    Check("telemetry_temp_c_plausible", "cold_chain", "ERROR",
          "SELECT avg(CASE WHEN temp_c < -40 OR temp_c > 45 THEN 1.0 ELSE 0.0 END) FROM silver.telemetry_reading WHERE NOT is_dropout",
          "<=", 0.001, "After unit normalisation, readings outside -40..45 C indicate a unit or parsing error."),
    Check("manifest_missing_partitions", "data_health", "ERROR",
          "SELECT count(*) FROM ops.manifest_reconciliation WHERE status = 'MISSING_PARTITION'", "==", 0,
          "A partition the ingestion job says it wrote is absent from the landing zone."),
    # ---------------------------------------------------------------- known source defects, sized
    Check("pos_duplicate_rate", "sales", "WARN",
          "SELECT sum(copies_received - 1) / sum(copies_received) FROM silver.pos_sales_line", "<=", 0.05,
          "At-least-once collector (KP-3104). Handled by dedup; alarm if it grows."),
    Check("pos_conflicting_duplicates", "sales", "ERROR",
          """SELECT count(*) FROM (SELECT txn_id, txn_line_no FROM bronze.pos_transactions
             GROUP BY 1, 2 HAVING count(DISTINCT hash(outlet_code, sku_code, event_ts, coalesce(qty, quantity_units), unit_price, discount_amount)) > 1)""",
          "==", 0, "Dedup keeps the first copy, which is only safe while copies are identical."),
    Check("pos_late_arrival_rate", "sales", "WARN",
          "SELECT avg(CASE WHEN days_late > 0 THEN 1.0 ELSE 0.0 END) FROM silver.pos_sales_line", "<=", 0.10,
          "Lines landing after their sale date. Handled by event dating; legacy report mis-dates these."),
    Check("pos_max_days_late", "sales", "WARN",
          "SELECT max(days_late) FROM silver.pos_sales_line", "<=", 7,
          "Restatement window: a week's sales can change for this many days after it closes."),
    Check("pos_uom_assumed_share", "sales", "WARN",
          "SELECT avg(CASE WHEN uom_source = 'assumed_EA_pre_drift' THEN 1.0 ELSE 0.0 END) FROM silver.pos_sales_line", "<=", 0.0,
          "Lines before the 2025-10-01 schema change carry no UOM and are assumed eaches."),
    Check("uom_table_missing_skus", "sales", "WARN",
          "SELECT count(*) FROM gold.dim_product WHERE missing_from_uom_table", "==", 0,
          "SKUs absent from uom_conversion; eaches fall back to product master case_pack."),
    Check("outlet_channel_churn_share", "master_data", "WARN",
          "SELECT count(DISTINCT outlet_code) / (SELECT count(*) FROM gold.dim_outlet) FROM gold.outlet_channel_change", "<=", 0.20,
          "Share of outlets reclassified in the period. High churn moves channel totals; confirm with Sales Ops."),
    Check("outlet_updates_after_delete", "master_data", "WARN",
          """SELECT count(DISTINCT o.outlet_code) FROM bronze.erp_outlet_master o
             JOIN (SELECT outlet_code, min(__op_ts) d FROM bronze.erp_outlet_master WHERE __op = 'D' GROUP BY 1) x
               ON x.outlet_code = o.outlet_code AND o.__op <> 'D' AND o.__op_ts > x.d""", "==", 0,
          "Outlets with ERP updates committed after their delete. Ignored (tombstone is terminal)."),
    Check("order_delete_before_updates", "orders", "WARN",
          """SELECT count(*) FROM (SELECT order_number,
               max(CASE WHEN __op = 'D' THEN __op_ts END) d, max(CASE WHEN __op <> 'D' THEN __op_ts END) u
             FROM bronze.erp_sales_order_header GROUP BY 1) WHERE d < u""", "==", 0,
          "Order deletes stamped earlier than the order's own updates; ordered latest-wins would resurrect them."),
    Check("cdc_late_extract_records", "master_data", "INFO",
          """SELECT count(*) FROM bronze.erp_outlet_master WHERE extract_date > date_add(to_date(substr(__op_ts, 1, 10)), 1)
             AND to_date(substr(__op_ts, 1, 10)) >= DATE'2025-01-01'"""),
    Check("partner_api_gross_uplift", "orders", "WARN",
          "SELECT max(estimated_gross_uplift_factor) FROM gold.order_source_profile", "<=", 1.02,
          "PARTNER_API order value vs other sources (open Finance ticket). Comparable value divides this out."),
    Check("telemetry_duplicate_rate", "cold_chain", "WARN",
          "SELECT sum(copies_received - 1) / sum(copies_received) FROM silver.telemetry_reading", "<=", 0.05),
    Check("telemetry_unit_inferred_share", "cold_chain", "WARN",
          "SELECT avg(CAST(unit_was_inferred AS INT)) FROM silver.telemetry_reading", "<=", 0.0,
          "temp_unit missing; contract says it is always populated."),
    Check("telemetry_firmware_with_clock_offset", "cold_chain", "WARN",
          "SELECT count(*) FROM silver.telemetry_clock_offset WHERE clock_offset_hours <> 0", "==", 0,
          "Firmware lines detected with an offset device clock; readings are corrected."),
    Check("telemetry_dropout_rate", "cold_chain", "WARN",
          "SELECT avg(CAST(is_dropout AS INT)) FROM silver.telemetry_reading", "<=", 0.02),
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
    Check("manifest_unreadable_files", "data_health", "WARN",
          "SELECT count(*) FROM ops.manifest_reconciliation WHERE status = 'UNREADABLE_FILE'", "==", 0,
          "Files listed in the manifest that cannot be read. Quarantined; rows counted as missing."),
    Check("manifest_rows_unaccounted", "data_health", "WARN",
          "SELECT coalesce(sum(rows_unaccounted), 0) FROM ops.manifest_reconciliation", "==", 0),
    Check("feed_volume_gaps", "data_health", "WARN",
          "SELECT count(*) FROM ops.data_gaps WHERE detected_by = 'volume_vs_trailing_28d_median'", "==", 0,
          "Days where a feed, gateway or warehouse delivered no or unusually little data (KP-3172)."),
    Check("erp_feeds_without_manifest", "data_health", "INFO",
          "SELECT count(DISTINCT feed) FROM ops.manifest_reconciliation WHERE status = 'NO_MANIFEST_COVERAGE'"),
]


def run(spark, log=print) -> list[str]:
    run_ts = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    rows, failed_errors = [], []
    for c in CHECKS:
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
        rows.append((c.name, c.domain, c.severity, status, observed, c.op,
                     None if c.threshold is None else float(c.threshold), c.why, c.sql, err, run_ts))
        flag = {"PASS": "ok  ", "FAIL": "FAIL", "INFO": "info"}.get(status, "ERR ")
        obs = "null" if observed is None else f"{observed:,.4f}".rstrip("0").rstrip(".")
        rule = f"{c.op} {c.threshold:g}" if c.op else ""
        log(f"  {flag} {c.severity:<5} {c.name:<40} {obs:>14} {rule}")
    schema = ("check_name string, domain string, severity string, status string, observed double, "
              "operator string, threshold double, why string, check_sql string, error string, run_at timestamp_ntz")
    (spark.createDataFrame(rows, schema).write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true").save(table_path("ops", "dq_results")))
    from .spark import register_tables
    register_tables(spark)
    if failed_errors:
        log(f"  {len(failed_errors)} ERROR-severity check(s) failed: {', '.join(failed_errors)}")
    return failed_errors
