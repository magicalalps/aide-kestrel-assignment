-- WMS scans. INCREMENTAL (MERGE on scan_id). event_ts is site-local wall clock
-- with no offset. Every site in warehouse_master is Asia/Kolkata today, but we
-- convert through the master's timezone column so a site in another zone would
-- be handled, not assumed.
--
-- Rows are never dropped. A scan with no readable time, no order number or no
-- event type cannot place an order in a warehouse cycle: it is QUARANTINED
-- (kept, excluded from gold). Unknown warehouses and event types are flagged.

CREATE OR REPLACE TEMP VIEW wms_new AS
WITH src AS (
  SELECT b.*,
         coalesce(scan_id, concat('nokey:', _source_file, ':', _source_row)) AS _scan_key
  FROM batch_wms_scan_events b
),
ranked AS (
  SELECT *,
         row_number() OVER (PARTITION BY _scan_key ORDER BY dt, _source_file, _source_row) AS copy_no,
         count(*) OVER (PARTITION BY _scan_key) AS copies
  FROM src
),
typed AS (
  SELECT r.*, upper(trim(r.event_type)) AS event_type_norm,
         to_timestamp_ntz(r.event_ts, 'yyyy-MM-dd HH:mm:ss') AS event_ts_local,
         w.timezone AS wh_timezone, (w.warehouse_code IS NULL) AS unknown_warehouse
  FROM ranked r
  LEFT JOIN silver.warehouse w ON w.warehouse_code = r.warehouse_code
  WHERE r.copy_no = 1
),
flagged AS (
  SELECT *,
         filter(array(
           CASE WHEN event_ts_local IS NULL THEN 'event_ts_unparseable' END,
           CASE WHEN order_number IS NULL THEN 'order_number_missing' END,
           CASE WHEN event_type IS NULL THEN 'event_type_missing' END
         ), x -> x IS NOT NULL) AS _blocking,
         filter(array(
           CASE WHEN scan_id IS NULL THEN 'scan_id_missing' END,
           CASE WHEN unknown_warehouse THEN 'warehouse_unknown' END,
           CASE WHEN event_type IS NOT NULL AND event_type_norm NOT IN
                ('RECEIVE', 'PUTAWAY', 'PICK', 'PACK', 'STAGE', 'DISPATCH') THEN 'event_type_unrecognised' END,
           CASE WHEN _rescued_data IS NOT NULL THEN 'value_rescued_from_type_conflict' END
         ), x -> x IS NOT NULL) AS _warnings
  FROM typed
)
SELECT
  _scan_key, scan_id, warehouse_code, event_type_norm AS event_type, order_number, sku_code, batch_id,
  CAST(qty_cases AS INT) AS qty_cases, pallet_id, CAST(dock_door AS INT) AS dock_door,
  operator_id, handheld_device,
  event_ts_local,
  convert_timezone(coalesce(wh_timezone, 'Asia/Kolkata'), 'Asia/Kolkata', event_ts_local) AS event_ts_ist,
  unknown_warehouse,
  to_date(dt) AS partition_date,
  CAST(copies AS INT) AS copies_received,
  concat(_blocking, _warnings) AS _dq_issues,
  CASE WHEN size(_blocking) > 0 THEN 'QUARANTINED'
       WHEN size(_warnings) > 0 THEN 'WARN' ELSE 'OK' END AS _dq_status,
  _rescued_data, _source_file, _source_row,
  '${run_id}' AS _updated_run_id
FROM flagged;

CREATE TABLE IF NOT EXISTS silver.wms_scan USING DELTA LOCATION '${lake}/silver/wms_scan'
AS SELECT * FROM wms_new WHERE false;

MERGE INTO silver.wms_scan t USING wms_new s ON t._scan_key = s._scan_key
WHEN MATCHED THEN UPDATE SET copies_received = t.copies_received + s.copies_received,
                             _updated_run_id = s._updated_run_id
WHEN NOT MATCHED THEN INSERT *;
