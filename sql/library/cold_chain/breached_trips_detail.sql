-- title: Breached trips in a date range, worst first
-- kpis: chilled_trip_breach_rate
-- answers: Which trips breached and how badly
-- param: from_date | date | 2026-06-01 | First service date
-- param: to_date | date | 2026-06-30 | Last service date
-- param: limit | int | 100 | Rows
SELECT device_id, vehicle_registration, service_date, telemetry_vendor, firmware_version,
       clock_offset_hours, modal_warehouse_code, valid_readings, excursion_readings,
       sustained_excursion_pairs, round(minutes_above_band_sustained) AS minutes_above_band,
       round(max_temp_c, 2) AS max_temp_c, excursion_readings_door_open
FROM gold.fct_reefer_trip
WHERE is_breached AND service_date BETWEEN {{from_date}} AND {{to_date}}
ORDER BY minutes_above_band_sustained DESC, max_temp_c DESC
LIMIT {{limit}}
