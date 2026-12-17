-- title: Why the excursion rate looked like a third: definitions compared
-- kpis: chilled_trip_breach_rate, excursion_reading_rate, trip_any_excursion_rate
-- answers: Is our excursion rate really a third of all trips
-- Each row is one way of counting. Only the last is the governed KPI.
SELECT '1. raw readings above 8, temp_value taken as Celsius (legacy reading)' AS definition,
       round(100 * sum(naive_excursion_readings) / sum(valid_readings), 1) AS pct, 'readings' AS unit_of_measure
FROM gold.fct_reefer_trip
UNION ALL
SELECT '2. readings above 8 C after Fahrenheit normalisation',
       round(100 * sum(excursion_readings) / sum(valid_readings), 1), 'readings' FROM gold.fct_reefer_trip
UNION ALL
SELECT '3. trips with any single reading above 8 C (feed contract definition)',
       round(100 * avg(CAST(has_any_excursion AS INT)), 1), 'trips' FROM gold.fct_reefer_trip WHERE has_adequate_coverage
UNION ALL
SELECT '4. trips with a sustained excursion: 2 consecutive readings above 8 C within 120 min (governed)',
       round(100 * avg(CAST(is_breached AS INT)), 1), 'trips' FROM gold.fct_reefer_trip WHERE has_adequate_coverage
ORDER BY definition
