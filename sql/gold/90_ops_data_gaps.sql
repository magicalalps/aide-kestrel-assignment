-- Missing-data detection (KP-3172: "gateway outages are invisible").
--
-- A hole in a feed looks like a quiet day. We build a complete date spine and
-- compare each day's volume to that series' trailing 28-day median, at feed
-- level and at the level where outages actually happen (gateway, warehouse).
-- Flags:
--   NO_DATA      zero rows on a day the series was otherwise live
--   LOW_VOLUME   below 50% of the trailing median
-- Combined with ops.manifest_reconciliation (files the job wrote but we could
-- not read), this answers "which days are missing data, and how would we know".

CREATE OR REPLACE TABLE ops.feed_daily_volume USING DELTA LOCATION '${lake}/ops/feed_daily_volume' AS
WITH series AS (
  SELECT 'pos_transactions' AS feed, 'feed' AS scope, 'ALL' AS scope_value, to_date(ingest_date) AS d, count(*) AS n FROM bronze.pos_transactions GROUP BY 4
  UNION ALL SELECT 'reefer_telemetry', 'feed', 'ALL', to_date(dt), count(*) FROM bronze.reefer_telemetry GROUP BY 4
  UNION ALL SELECT 'reefer_telemetry', 'gateway', gateway_id, to_date(dt), count(*) FROM bronze.reefer_telemetry GROUP BY 3, 4
  UNION ALL SELECT 'wms_scan_events', 'feed', 'ALL', to_date(dt), count(*) FROM bronze.wms_scan_events GROUP BY 4
  UNION ALL SELECT 'wms_scan_events', 'warehouse', warehouse_code, to_date(dt), count(*) FROM bronze.wms_scan_events GROUP BY 3, 4
  UNION ALL SELECT 'erp_sales_order_header', 'feed', 'ALL', to_date(extract_date), count(*) FROM bronze.erp_sales_order_header GROUP BY 4
),
dims AS (SELECT DISTINCT feed, scope, scope_value FROM series),
spine AS (
  SELECT x.feed, x.scope, x.scope_value, c.calendar_date AS d
  FROM dims x CROSS JOIN silver.dim_date c
),
filled AS (
  SELECT sp.feed, sp.scope, sp.scope_value, sp.d AS volume_date, coalesce(s.n, 0) AS row_count
  FROM spine sp LEFT JOIN series s USING (feed, scope, scope_value, d)
),
baseline AS (
  SELECT *,
         percentile_approx(row_count, 0.5) OVER (PARTITION BY feed, scope, scope_value ORDER BY volume_date
                                     ROWS BETWEEN 28 PRECEDING AND 1 PRECEDING) AS trailing_median
  FROM filled
)
SELECT *,
       round(row_count / nullif(trailing_median, 0), 3) AS ratio_to_baseline,
       CASE WHEN trailing_median IS NULL OR trailing_median = 0 THEN 'NO_BASELINE'
            WHEN row_count = 0 THEN 'NO_DATA'
            WHEN row_count < 0.5 * trailing_median THEN 'LOW_VOLUME'
            ELSE 'OK' END AS volume_status
FROM baseline;

CREATE OR REPLACE TABLE ops.data_gaps USING DELTA LOCATION '${lake}/ops/data_gaps' AS
SELECT volume_date AS gap_date, feed, scope, scope_value, row_count,
       CAST(trailing_median AS BIGINT) AS expected_approx, volume_status AS gap_type,
       'volume_vs_trailing_28d_median' AS detected_by
FROM ops.feed_daily_volume WHERE volume_status IN ('NO_DATA', 'LOW_VOLUME')
UNION ALL
SELECT to_date(partition_date), feed, 'file', partition, rows_readable, rows_expected, status,
       'manifest_reconciliation'
FROM ops.manifest_reconciliation WHERE status NOT IN ('OK', 'NO_MANIFEST_COVERAGE');
