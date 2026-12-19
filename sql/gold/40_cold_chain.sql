-- Cold chain. One row per reefer trip.
--
-- Trip. The feed has no trip id, and route_code / warehouse_code change on
-- nearly every reading (~19 routes per device per day), so they cannot define
-- a trip. A trip is therefore one device on one IST service day. This is the
-- largest assumption in the cold-chain numbers and is recorded as such.
--
-- Excursion. The contract defines an excursion as "any reading above the band".
-- At ~20 readings a day that makes a trip "breached" whenever one reading
-- (often a door-open blip) tops 8 C. We define:
--   excursion reading     valid reading with temp_c > 8.0
--   sustained excursion   two consecutive valid readings above 8.0 C no more
--                         than 120 minutes apart: product was out of band for
--                         a whole sampling interval, not a single blip
--   breached trip         a trip with at least one sustained excursion
-- Both the strict "any reading" and the sustained figure are published, so the
-- definition can be argued about with numbers on the table.
--
-- Readings silver QUARANTINED (implausible temperature after unit conversion)
-- are counted per trip but never used as valid readings. Readings with no
-- device or no readable time cannot be placed in a trip and are left out.
--
-- INCREMENTAL by service_month: only months with new readings are rebuilt.

CREATE OR REPLACE TABLE gold.fct_reefer_trip USING DELTA LOCATION '${lake}/gold/fct_reefer_trip'
PARTITIONED BY (service_month) AS
WITH r AS (
  SELECT device_id, service_date, telemetry_vendor, firmware_version, vehicle_registration,
         reading_ts_ist, temp_c, temp_value_raw, is_dropout, door_open, clock_offset_hours,
         unit_was_inferred, warehouse_code, gateway_id,
         (_dq_status = 'QUARANTINED') AS is_quarantined, _source_file, _source_row
  FROM silver.telemetry_reading
  WHERE device_id IS NOT NULL AND service_date IS NOT NULL AND ${scope}
),
v AS (
  SELECT *,
         lag(temp_c)         OVER w AS prev_temp_c,
         lag(reading_ts_ist) OVER w AS prev_ts
  FROM r WHERE NOT is_dropout AND NOT is_quarantined
  -- two readings can share a timestamp: order by source position too, so "previous" is deterministic
  WINDOW w AS (PARTITION BY device_id, service_date ORDER BY reading_ts_ist, _source_file, _source_row)
),
pairs AS (
  SELECT *,
         (temp_c > 8.0 AND prev_temp_c > 8.0
          AND (unix_timestamp(reading_ts_ist) - unix_timestamp(prev_ts)) <= 7200) AS is_sustained_pair,
         CASE WHEN temp_c > 8.0 AND prev_temp_c > 8.0
              THEN (unix_timestamp(reading_ts_ist) - unix_timestamp(prev_ts)) / 60.0 END AS pair_minutes
  FROM v
),
valid_agg AS (
  SELECT device_id, service_date,
         count(*) AS valid_readings,
         sum(CASE WHEN temp_c > 8.0 THEN 1 ELSE 0 END) AS excursion_readings,
         sum(CASE WHEN temp_c > 8.0 AND door_open THEN 1 ELSE 0 END) AS excursion_readings_door_open,
         sum(CASE WHEN temp_c < 2.0 THEN 1 ELSE 0 END) AS below_band_readings,
         sum(CASE WHEN is_sustained_pair THEN 1 ELSE 0 END) AS sustained_pairs,
         coalesce(sum(CASE WHEN is_sustained_pair THEN pair_minutes END), 0) AS minutes_above_band_sustained,
         max(temp_c) AS max_temp_c, percentile_approx(temp_c, 0.5) AS median_temp_c,
         -- what the raw feed says if you trust temp_value as Celsius
         sum(CASE WHEN temp_value_raw > 8.0 THEN 1 ELSE 0 END) AS naive_excursion_readings
  FROM pairs GROUP BY 1, 2
),
all_agg AS (
  SELECT device_id, service_date,
         max(telemetry_vendor) AS telemetry_vendor, max(firmware_version) AS firmware_version,
         max(vehicle_registration) AS vehicle_registration,
         max(clock_offset_hours) AS clock_offset_hours,
         count(*) AS readings, sum(CASE WHEN is_dropout THEN 1 ELSE 0 END) AS dropout_readings,
         sum(CASE WHEN unit_was_inferred THEN 1 ELSE 0 END) AS unit_inferred_readings,
         sum(CASE WHEN is_quarantined THEN 1 ELSE 0 END) AS quarantined_readings,
         min(reading_ts_ist) AS first_reading_ist, max(reading_ts_ist) AS last_reading_ist,
         mode(warehouse_code, true) AS modal_warehouse_code  -- deterministic: lowest code wins a tie
  FROM r GROUP BY 1, 2
)
SELECT a.device_id, a.service_date, date_format(a.service_date, 'yyyy-MM') AS service_month,
       d.fiscal_year, d.fiscal_quarter, d.fiscal_year_quarter,
       a.telemetry_vendor, a.firmware_version, a.vehicle_registration, a.clock_offset_hours,
       a.modal_warehouse_code,
       CASE WHEN v.median_temp_c < -5 THEN 'FROZEN' ELSE 'CHILLED' END AS trip_temperature_class,
       a.readings, a.dropout_readings, coalesce(v.valid_readings, 0) AS valid_readings,
       a.unit_inferred_readings, a.quarantined_readings,
       coalesce(v.excursion_readings, 0) AS excursion_readings,
       coalesce(v.excursion_readings_door_open, 0) AS excursion_readings_door_open,
       coalesce(v.below_band_readings, 0) AS below_band_readings,
       coalesce(v.sustained_pairs, 0) AS sustained_excursion_pairs,
       coalesce(v.minutes_above_band_sustained, 0) AS minutes_above_band_sustained,
       v.max_temp_c, v.median_temp_c,
       coalesce(v.excursion_readings, 0) > 0 AS has_any_excursion,
       coalesce(v.sustained_pairs, 0) > 0 AS is_breached,
       coalesce(v.naive_excursion_readings, 0) AS naive_excursion_readings,
       coalesce(v.valid_readings, 0) >= 6 AS has_adequate_coverage,
       a.first_reading_ist, a.last_reading_ist
FROM all_agg a
LEFT JOIN valid_agg v USING (device_id, service_date)
LEFT JOIN silver.dim_date d ON d.calendar_date = a.service_date;
