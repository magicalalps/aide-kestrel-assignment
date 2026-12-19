-- Reefer telemetry: one row per distinct reading, in Celsius, on a corrected
-- clock. INCREMENTAL (MERGE on the reading's content key).
--
--  * Dedup: at-least-once delivery, no reading id. A duplicate is a row identical
--    in every source column; we keep one and count copies.
--  * Unit. temp_unit spellings are normalised (c, cs, celsius -> C; f,
--    fahrenheit -> F; k, kelvin -> K). Where it is missing or unrecognised the
--    scale is read from the values. A single reading above 150 can only be
--    Kelvin. Otherwise the median reading of that device on that day decides,
--    because a reefer runs at -25..+10 C, i.e.
--        median > 150         Kelvin       (248..283 K)
--        median 25..150       Fahrenheit   (-13..50 F; as Celsius it would be a hot box)
--        median <= 25         ambiguous: Celsius, or frozen goods in Fahrenheit
--    In the ambiguous band the device's own history decides, then the vendor's,
--    then Celsius is assumed. Each reading records how its unit was decided
--    (unit_basis). All temperatures are published in Celsius (temp_c).
--  * Rows are never dropped. Readings with no device, no readable time, or a
--    temperature outside -40..45 C after conversion are QUARANTINED (kept,
--    excluded from gold); a missing temperature is a dropout, kept and flagged.
--  * Time base: reading_ts is labelled UTC (Z) and we trust the label; service
--    date is the IST date of the corrected reading.

CREATE OR REPLACE TEMP VIEW tel_new AS
WITH src AS (
  SELECT b.*,
         xxhash64(device_id, reading_ts, telemetry_vendor, firmware_version, vehicle_registration,
                  route_code, warehouse_code, gateway_id, temp_value, temp_unit, humidity_pct,
                  door_open_flag, gps_lat, gps_lon, battery_pct) AS _reading_key
  FROM batch_reefer_telemetry b
),
ranked AS (
  SELECT *,
         row_number() OVER (PARTITION BY _reading_key, device_id, reading_ts ORDER BY dt, _source_file, _source_row) AS copy_no,
         count(*) OVER (PARTITION BY _reading_key, device_id, reading_ts) AS copies
  FROM src
),
device_day AS (
  SELECT device_id, dt, percentile_approx(temp_value, 0.5) AS dd_median
  FROM ranked WHERE copy_no = 1 AND temp_value IS NOT NULL GROUP BY device_id, dt
),
ctx AS (
  SELECT r.*,
         ${TEMP_UNIT:r.temp_unit} AS unit_feed,
         d.dd_median,
         CASE WHEN r.temp_value > 150 OR d.dd_median > 150 THEN 'K'
              WHEN d.dd_median > 25 THEN 'F' END AS unit_from_values,
         ed.known_unit AS device_unit,
         CASE WHEN ev.distinct_units = 1 THEN ev.known_unit END AS vendor_unit,
         co.clock_offset_hours AS co_hours
  FROM ranked r
  LEFT JOIN device_day d ON d.device_id = r.device_id AND d.dt = r.dt
  LEFT JOIN silver.telemetry_unit_evidence ed ON ed.level = 'device' AND ed.key = r.device_id
  LEFT JOIN silver.telemetry_unit_evidence ev ON ev.level = 'vendor' AND ev.key = r.telemetry_vendor
  LEFT JOIN silver.telemetry_clock_offset co ON co.firmware_version = r.firmware_version
  WHERE r.copy_no = 1
),
resolved AS (
  SELECT *,
         CASE WHEN unit_feed IN ('C', 'F', 'K') THEN 'feed'
              WHEN unit_from_values IS NOT NULL THEN 'inferred_from_values'
              WHEN device_unit IS NOT NULL THEN 'inferred_from_device_history'
              WHEN vendor_unit IS NOT NULL THEN 'inferred_from_vendor_history'
              ELSE 'assumed_celsius' END AS unit_basis,
         CASE WHEN unit_feed IN ('C', 'F', 'K') THEN unit_feed
              ELSE coalesce(unit_from_values, device_unit, vendor_unit, 'C') END AS unit_resolved,
         to_timestamp_ntz(reading_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'") AS reading_ts_device
  FROM ctx
),
converted AS (
  SELECT *,
         CAST(CASE unit_resolved WHEN 'F' THEN (temp_value - 32) * 5.0 / 9.0
                                 WHEN 'K' THEN temp_value - 273.15
                                 ELSE temp_value END AS DOUBLE) AS temp_c,
         reading_ts_device - make_dt_interval(0, coalesce(co_hours, 0), 0, 0) AS reading_ts_utc
  FROM resolved
),
flagged AS (
  SELECT *,
         filter(array(
           CASE WHEN device_id IS NULL THEN 'device_missing' END,
           CASE WHEN reading_ts_device IS NULL THEN 'reading_ts_unparseable' END,
           CASE WHEN temp_c < -40 OR temp_c > 45 THEN 'temp_implausible' END
         ), x -> x IS NOT NULL) AS _blocking,
         filter(array(
           CASE WHEN temp_value IS NULL THEN 'temp_missing_dropout' END,
           CASE WHEN unit_feed = 'UNRECOGNISED' THEN 'unit_unrecognised' END,
           CASE WHEN temp_unit IS NOT NULL AND unit_feed IN ('C', 'F', 'K') AND unit_feed <> temp_unit THEN 'unit_spelling_normalised' END,
           CASE WHEN temp_value IS NOT NULL AND unit_basis LIKE 'inferred%' THEN 'unit_missing_inferred' END,
           CASE WHEN temp_value IS NOT NULL AND unit_basis = 'assumed_celsius' THEN 'unit_missing_assumed_celsius' END,
           CASE WHEN unit_basis = 'feed' AND ((unit_from_values IS NOT NULL AND unit_from_values <> unit_feed)
                                              OR (unit_feed = 'K' AND dd_median <= 150))
                THEN 'unit_conflicts_with_values' END,
           CASE WHEN co_hours IS NULL THEN 'clock_offset_unknown' END,
           CASE WHEN _rescued_data IS NOT NULL THEN 'value_rescued_from_type_conflict' END
         ), x -> x IS NOT NULL) AS _warnings
  FROM converted
)
SELECT
  _reading_key, reading_ts AS reading_ts_raw,
  device_id, vehicle_registration, telemetry_vendor, firmware_version,
  route_code, warehouse_code, gateway_id,
  reading_ts_device,
  coalesce(co_hours, 0) AS clock_offset_hours,
  reading_ts_utc,
  reading_ts_utc + INTERVAL 5 HOURS 30 MINUTES                  AS reading_ts_ist,
  to_date(reading_ts_utc + INTERVAL 5 HOURS 30 MINUTES)         AS service_date,
  date_format(reading_ts_utc + INTERVAL 5 HOURS 30 MINUTES, 'yyyy-MM') AS service_month,
  temp_value AS temp_value_raw, temp_unit AS temp_unit_raw, unit_resolved, unit_basis,
  (unit_basis <> 'feed') AS unit_was_inferred,
  temp_c,
  (temp_value IS NULL)                                          AS is_dropout,
  humidity_pct, CAST(door_open_flag AS BOOLEAN) AS door_open, battery_pct, gps_lat, gps_lon,
  to_date(dt) AS partition_date,
  CAST(copies AS INT) AS copies_received,
  concat(_blocking, _warnings)                                  AS _dq_issues,
  CASE WHEN size(_blocking) > 0 THEN 'QUARANTINED'
       WHEN size(_warnings) > 0 THEN 'WARN' ELSE 'OK' END       AS _dq_status,
  _rescued_data, _source_file, _source_row,
  '${run_id}'                                                   AS _updated_run_id
FROM flagged;

CREATE TABLE IF NOT EXISTS silver.telemetry_reading USING DELTA LOCATION '${lake}/silver/telemetry_reading'
PARTITIONED BY (service_month) AS SELECT * FROM tel_new WHERE false;

MERGE INTO silver.telemetry_reading t USING tel_new s
ON t._reading_key = s._reading_key AND t.device_id <=> s.device_id AND t.reading_ts_raw <=> s.reading_ts_raw
WHEN MATCHED THEN UPDATE SET copies_received = t.copies_received + s.copies_received,
                             _updated_run_id = s._updated_run_id
WHEN NOT MATCHED THEN INSERT *;
