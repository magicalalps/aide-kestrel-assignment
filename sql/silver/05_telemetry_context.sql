-- Telemetry inference context: what each device, vendor and firmware line is
-- known to do, from all telemetry received so far. Small; rebuilt every run.
-- If a decision here changes for a device, vendor or firmware already seen,
-- the pipeline rebuilds silver.telemetry_reading in full (see kestrel.pipeline).
--
-- Unit evidence (KP-3140): the unit each device and vendor reports on rows where
-- temp_unit IS populated (spellings normalised: c, cs, celsius -> C, etc.).
-- Used for readings with no unit whose values alone cannot settle the scale.
--
-- Clock: one firmware line runs a fixed offset. We detect it from the data:
-- for each firmware, the earliest reading time relative to its partition
-- date. Healthy firmware starts at ~0h; an offset firmware starts at ~+Nh.
-- Offsets under one hour are treated as zero.

CREATE OR REPLACE TABLE silver.telemetry_unit_evidence USING DELTA LOCATION '${lake}/silver/telemetry_unit_evidence' AS
WITH u AS (
  SELECT device_id, telemetry_vendor, ${TEMP_UNIT:temp_unit} AS unit
  FROM stg_reefer_telemetry WHERE temp_unit IS NOT NULL
),
dev AS (SELECT device_id AS key, unit, count(*) AS n FROM u WHERE unit <> 'UNRECOGNISED' AND device_id IS NOT NULL GROUP BY 1, 2),
ven AS (SELECT telemetry_vendor AS key, unit, count(*) AS n FROM u WHERE unit <> 'UNRECOGNISED' AND telemetry_vendor IS NOT NULL GROUP BY 1, 2)
SELECT 'device' AS level, key, max_by(unit, n) AS known_unit, count(*) AS distinct_units, sum(n) AS rows_with_unit
FROM dev GROUP BY key
UNION ALL
SELECT 'vendor', key, max_by(unit, n), count(*), sum(n) FROM ven GROUP BY key;

CREATE OR REPLACE TABLE silver.telemetry_clock_offset USING DELTA LOCATION '${lake}/silver/telemetry_clock_offset' AS
WITH h AS (
  SELECT firmware_version,
         (unix_timestamp(to_timestamp_ntz(reading_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'"))
          - unix_timestamp(CAST(to_date(dt) AS TIMESTAMP_NTZ))) / 3600.0 AS hours_after_partition_start
  FROM stg_reefer_telemetry
  WHERE firmware_version IS NOT NULL AND to_timestamp_ntz(reading_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'") IS NOT NULL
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
