-- Warehouse cycle time. One row per (order, warehouse) that has any scan.
--
-- Dock-to-dispatch: first RECEIVE scan to last DISPATCH scan for the same order
-- at the same warehouse. A cycle is valid only if both ends exist and dispatch
-- is not before receipt. Scans are dropped by handhelds (the contract says so,
-- and ~6.5% of events are missing), and an order's scans are spread over
-- several sites and days, so most orders do not stitch. The KPI is reported
-- with its coverage; a median over a small, possibly biased subset is labelled
-- indicative, never silently presented as the whole picture.
--
-- Plausibility: a chilled DC turns stock in hours to days. A stitched cycle
-- longer than 72 hours almost certainly joins scans of unrelated handlings that
-- happen to share an order number, so only cycles of 0-72h count towards the
-- KPI. The threshold is a judgement; the query library exposes it as a parameter.
--
-- Scans silver QUARANTINED are left out. INCREMENTAL by order_number: an order
-- with a new scan, or a changed ERP order, has all its rows re-derived.

CREATE OR REPLACE TABLE gold.fct_order_cycle USING DELTA LOCATION '${lake}/gold/fct_order_cycle' AS
WITH agg AS (
  SELECT order_number, warehouse_code,
         count(*) AS scans,
         count(DISTINCT event_type) AS distinct_stages,
         min(CASE WHEN event_type = 'RECEIVE'  THEN event_ts_ist END) AS first_receive_ist,
         min(CASE WHEN event_type = 'PICK'     THEN event_ts_ist END) AS first_pick_ist,
         max(CASE WHEN event_type = 'DISPATCH' THEN event_ts_ist END) AS last_dispatch_ist,
         array_sort(collect_set(event_type)) AS stages_seen
  FROM silver.wms_scan WHERE _dq_status <> 'QUARANTINED' AND ${scope} GROUP BY 1, 2
)
SELECT a.*,
       w.region_name,
       (o.warehouse_code = a.warehouse_code) AS matches_erp_order_warehouse,
       to_date(a.last_dispatch_ist) AS dispatch_date,
       date_format(a.last_dispatch_ist, 'yyyy-MM') AS dispatch_month,
       (unix_timestamp(a.last_dispatch_ist) - unix_timestamp(a.first_receive_ist)) / 3600.0 AS dock_to_dispatch_hours,
       (unix_timestamp(a.last_dispatch_ist) - unix_timestamp(a.first_pick_ist)) / 3600.0 AS pick_to_dispatch_hours,
       CASE WHEN a.first_receive_ist IS NULL OR a.last_dispatch_ist IS NULL THEN 'MISSING_END'
            WHEN a.last_dispatch_ist < a.first_receive_ist THEN 'DISPATCH_BEFORE_RECEIVE'
            ELSE 'VALID' END AS dock_to_dispatch_status,
       (a.first_receive_ist IS NOT NULL AND a.last_dispatch_ist >= a.first_receive_ist
        AND (unix_timestamp(a.last_dispatch_ist) - unix_timestamp(a.first_receive_ist)) <= 72 * 3600) AS is_plausible_cycle
FROM agg a
LEFT JOIN silver.warehouse w ON w.warehouse_code = a.warehouse_code
LEFT JOIN (SELECT order_number, warehouse_code FROM silver.sales_order) o ON o.order_number = a.order_number;
