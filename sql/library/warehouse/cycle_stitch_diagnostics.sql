-- title: Why warehouse cycle time cannot be trusted: stitching diagnostics
-- kpis: cycle_stitch_coverage
-- answers: How complete are warehouse scan sequences
SELECT dock_to_dispatch_status,
       CASE WHEN dock_to_dispatch_status <> 'VALID' THEN 'n/a'
            WHEN dock_to_dispatch_hours <= 72 THEN '0-72h (plausible)'
            WHEN dock_to_dispatch_hours <= 720 THEN '3-30 days'
            ELSE '>30 days' END AS cycle_length_band,
       count(*) AS order_warehouse_groups,
       round(100 * count(*) / sum(count(*)) OVER (), 2) AS pct,
       round(100 * avg(CAST(matches_erp_order_warehouse AS INT)), 1) AS pct_at_erp_order_warehouse,
       round(avg(distinct_stages), 2) AS avg_distinct_stages_seen
FROM gold.fct_order_cycle
GROUP BY 1, 2 ORDER BY 1, 2
