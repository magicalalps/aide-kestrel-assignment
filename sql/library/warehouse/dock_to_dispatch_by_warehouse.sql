-- title: Median dock-to-dispatch cycle time by warehouse, with coverage
-- kpis: dock_to_dispatch_hours, cycle_stitch_coverage
-- answers: Median dock-to-dispatch cycle time by warehouse
-- param: max_hours | int | 72 | Longest cycle counted as plausible
-- param: from_date | date | 2025-01-01 | First dispatch date
-- param: to_date | date | 2026-06-30 | Last dispatch date
-- READ THE COVERAGE COLUMN. Under 1% of order-warehouse scan groups stitch
-- into a plausible cycle; the median is indicative only (KPI status: not fit for decision).
SELECT c.warehouse_code, w.warehouse_name, w.region_name,
       count(*)                                                     AS order_warehouse_groups,
       sum(CASE WHEN c.dock_to_dispatch_status = 'VALID' AND c.dock_to_dispatch_hours <= {{max_hours}}
                 AND c.dispatch_date BETWEEN {{from_date}} AND {{to_date}} THEN 1 ELSE 0 END) AS plausible_cycles,
       round(100 * avg(CASE WHEN c.dock_to_dispatch_status = 'VALID' AND c.dock_to_dispatch_hours <= {{max_hours}} THEN 1.0 ELSE 0.0 END), 3) AS coverage_pct,
       round(percentile_approx(CASE WHEN c.dock_to_dispatch_status = 'VALID' AND c.dock_to_dispatch_hours <= {{max_hours}}
                 AND c.dispatch_date BETWEEN {{from_date}} AND {{to_date}} THEN c.dock_to_dispatch_hours END, 0.5), 2) AS median_dock_to_dispatch_hours,
       round(percentile_approx(CASE WHEN c.dock_to_dispatch_status = 'VALID' AND c.dock_to_dispatch_hours <= {{max_hours}}
                 AND c.dispatch_date BETWEEN {{from_date}} AND {{to_date}} THEN c.dock_to_dispatch_hours END, 0.9), 2) AS p90_hours
FROM gold.fct_order_cycle c
LEFT JOIN gold.dim_warehouse w USING (warehouse_code)
GROUP BY c.warehouse_code, w.warehouse_name, w.region_name
ORDER BY c.warehouse_code
