-- Reefer telemetry: one row per distinct reading, in Celsius, on a corrected clock.
--
--  * Dedup: at-least-once delivery, no reading id. A duplicate is a row identical
--    in every source column; we keep one and count copies.
--  * Unit (KP-3140): COLDEYE reports Fahrenheit, THERMLOG Celsius, and temp_unit
--    is null on ~8% of rows from both. The contract says the field is always
--    populated; it is not. Null units are filled with the unit that vendor
--    reports on every row where it does populate it (derived, not hardcoded).
--  * Clock: one firmware line runs a fixed offset. We detect it from the data:
--    for each firmware, the earliest reading time relative to its partition
--    date. Healthy firmware starts at ~0h; an offset firmware starts at ~+Nh.
--    Offsets under one hour are treated as zero.
--  * Time base: reading_ts is labelled UTC (Z) and we trust the label; service
--    date is the IST date of the corrected reading.

CREATE OR REPLACE TABLE silver.telemetry_vendor_unit USING DELTA LOCATION '${lake}/silver/telemetry_vendor_unit' AS
SELECT telemetry_vendor,
       max_by(temp_unit, n) AS inferred_unit,
       sum(n) AS rows_with_unit,
       count(*) AS distinct_units_seen
FROM (SELECT telemetry_vendor, temp_unit, count(*) AS n
      FROM bronze.reefer_telemetry WHERE temp_unit IS NOT NULL GROUP BY 1, 2)
GROUP BY telemetry_vendor;

CREATE OR REPLACE TABLE silver.telemetry_clock_offset USING DELTA LOCATION '${lake}/silver/telemetry_clock_offset' AS
WITH h AS (
  SELECT firmware_version,
         (unix_timestamp(to_timestamp_ntz(reading_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'"))
          - unix_timestamp(CAST(to_date(dt) AS TIMESTAMP_NTZ))) / 3600.0 AS hours_after_partition_start
  FROM bronze.reefer_telemetry
)
SELECT firmware_version,
       count(*) AS readings,
       percentile_approx(hours_after_partition_start, 0.001) AS p001_hours,
       percentile_approx(hours_after_partition_start, 0.999) AS p999_hours,
       avg(CASE WHEN hours_after_partition_start >= 24 THEN 1.0 ELSE 0.0 END) AS share_after_partition_day,
       CASE WHEN percentile_approx(hours_after_partition_start, 0.001) >= 1
            THEN CAST(floor(percentile_approx(hours_after_partition_start, 0.001)) AS INT)
            ELSE 0 END AS clock_offset_hours
FROM h GROUP BY firmware_version;

CREATE OR REPLACE TABLE silver.telemetry_reading USING DELTA LOCATION '${lake}/silver/telemetry_reading'
PARTITIONED BY (service_month) AS
WITH src AS (
  SELECT *,
         row_number() OVER (PARTITION BY device_id, reading_ts, telemetry_vendor, firmware_version,
                                         vehicle_registration, route_code, warehouse_code, gateway_id,
                                         temp_value, temp_unit, humidity_pct, door_open_flag,
                                         gps_lat, gps_lon, battery_pct
                            ORDER BY dt, _source_file, _source_row) AS copy_no,
         count(*) OVER (PARTITION BY device_id, reading_ts, telemetry_vendor, firmware_version,
                                     vehicle_registration, route_code, warehouse_code, gateway_id,
                                     temp_value, temp_unit, humidity_pct, door_open_flag,
                                     gps_lat, gps_lon, battery_pct) AS copies_received
  FROM bronze.reefer_telemetry
),
fixed AS (
  SELECT s.*,
         coalesce(s.temp_unit, vu.inferred_unit) AS unit_resolved,
         co.clock_offset_hours,
         to_timestamp_ntz(s.reading_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'")
           - make_dt_interval(0, co.clock_offset_hours, 0, 0) AS reading_ts_utc
  FROM src s
  JOIN silver.telemetry_vendor_unit vu ON vu.telemetry_vendor = s.telemetry_vendor
  JOIN silver.telemetry_clock_offset co ON co.firmware_version = s.firmware_version
  WHERE s.copy_no = 1
)
SELECT
  device_id, vehicle_registration, telemetry_vendor, firmware_version,
  route_code, warehouse_code, gateway_id,
  to_timestamp_ntz(reading_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'") AS reading_ts_device,
  clock_offset_hours,
  reading_ts_utc,
  reading_ts_utc + INTERVAL 5 HOURS 30 MINUTES                  AS reading_ts_ist,
  to_date(reading_ts_utc + INTERVAL 5 HOURS 30 MINUTES)         AS service_date,
  date_format(reading_ts_utc + INTERVAL 5 HOURS 30 MINUTES, 'yyyy-MM') AS service_month,
  temp_value AS temp_value_raw, temp_unit AS temp_unit_raw, unit_resolved,
  (temp_unit IS NULL) AS unit_was_inferred,
  CAST(CASE WHEN unit_resolved = 'F' THEN (temp_value - 32) * 5.0 / 9.0
            ELSE temp_value END AS DOUBLE)                      AS temp_c,
  (temp_value IS NULL)                                          AS is_dropout,
  humidity_pct, CAST(door_open_flag AS BOOLEAN) AS door_open, battery_pct, gps_lat, gps_lon,
  to_date(dt) AS partition_date,
  CAST(copies_received AS INT) AS copies_received,
  _source_file, _source_row
FROM fixed;
