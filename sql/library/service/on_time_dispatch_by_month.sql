-- title: On-time dispatch rate and dispatch recording rate by month
-- kpis: on_time_dispatch_rate, dispatch_recorded_rate
-- answers: What is our service level
-- param: from_month | month | 2025-01 | First order month
-- param: to_month | month | 2026-06 | Last order month
-- The ERP never records delivery, so OTIF is not measurable. This is a
-- dispatch-based proxy, and two thirds of orders never reach DISPATCHED in the ERP.
SELECT calendar_month AS order_month,
       count(*) AS orders,
       round(100 * avg(CAST(has_dispatch_recorded AS INT)), 1) AS dispatch_recorded_pct,
       round(100 * avg(CAST(dispatched_on_time AS INT)), 2) AS on_time_dispatch_pct_of_dispatched
FROM gold.fct_order
WHERE calendar_month BETWEEN {{from_month}} AND {{to_month}}
GROUP BY calendar_month ORDER BY calendar_month
