-- title: Chilled trip breach rate by month (and by vendor or warehouse)
-- kpis: chilled_trip_breach_rate, excursion_reading_rate, trip_any_excursion_rate
-- answers: What proportion of chilled trips breached temperature, by month
-- param: from_month | month | 2025-01 | First service month
-- param: to_month | month | 2026-06 | Last service month
-- Carrier is not available: telemetry carries no carrier, and no master links
-- vehicles or devices to carrier_master. See KPI catalogue. Vendor and modal
-- warehouse are the closest available cuts.
SELECT service_month,
       count(*)                                                     AS trips,
       sum(CAST(is_breached AS INT))                                AS breached_trips,
       round(100 * avg(CAST(is_breached AS INT)), 2)                AS breach_rate_pct,
       round(100 * avg(CAST(has_any_excursion AS INT)), 1)          AS any_reading_above_8c_pct,
       round(100 * sum(excursion_readings) / sum(valid_readings), 2) AS excursion_reading_rate_pct,
       round(100 * avg(CASE WHEN telemetry_vendor = 'THERMLOG' THEN CAST(is_breached AS INT) END), 2) AS breach_rate_thermlog_pct,
       round(100 * avg(CASE WHEN telemetry_vendor = 'COLDEYE'  THEN CAST(is_breached AS INT) END), 2) AS breach_rate_coldeye_pct
FROM gold.fct_reefer_trip
WHERE trip_temperature_class = 'CHILLED'
  AND has_adequate_coverage
  AND service_month BETWEEN {{from_month}} AND {{to_month}}
GROUP BY service_month
ORDER BY service_month
