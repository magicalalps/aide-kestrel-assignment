-- WMS scans. event_ts is site-local wall clock with no offset. Every site in
-- warehouse_master is Asia/Kolkata today, but we convert through the master's
-- timezone column so a site in another zone would be handled, not assumed.
CREATE OR REPLACE TABLE silver.wms_scan USING DELTA LOCATION '${lake}/silver/wms_scan' AS
SELECT
  s.scan_id, s.warehouse_code, s.event_type, s.order_number, s.sku_code, s.batch_id,
  CAST(s.qty_cases AS INT) AS qty_cases, s.pallet_id, CAST(s.dock_door AS INT) AS dock_door,
  s.operator_id, s.handheld_device,
  to_timestamp_ntz(s.event_ts, 'yyyy-MM-dd HH:mm:ss') AS event_ts_local,
  convert_timezone(coalesce(w.timezone, 'Asia/Kolkata'), 'Asia/Kolkata',
                   to_timestamp_ntz(s.event_ts, 'yyyy-MM-dd HH:mm:ss')) AS event_ts_ist,
  (w.warehouse_code IS NULL) AS unknown_warehouse,
  to_date(s.dt) AS partition_date,
  s._source_file, s._source_row
FROM bronze.wms_scan_events s
LEFT JOIN silver.warehouse w ON w.warehouse_code = s.warehouse_code;
