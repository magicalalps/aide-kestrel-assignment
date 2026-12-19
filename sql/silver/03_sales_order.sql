-- Sales orders: current state per order. INCREMENTAL.
--
-- batch_erp_sales_order_header holds only the CDC records loaded since this
-- table was last built (all of them on a full refresh). An order's state
-- depends on its whole history, so for every order touched by the batch we
-- re-derive the state from all of that order's records and MERGE it in.
-- Ordering and delete rules are those of 02_erp_master.sql.
--
-- Bad records (no key, unparseable commit time, unknown operation) are not
-- applied and are kept in silver.sales_order_rejected. An order whose
-- order_date cannot be read is kept, flagged QUARANTINED, and left out of gold.

CREATE OR REPLACE TEMP VIEW so_cdc AS
SELECT *,
       to_timestamp_ntz(__op_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'") AS op_ts_utc,
       filter(array(
         CASE WHEN order_number IS NULL THEN 'key_missing' END,
         CASE WHEN to_timestamp_ntz(__op_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'") IS NULL THEN 'op_ts_unparseable' END,
         CASE WHEN __op IS NULL OR __op NOT IN ('I', 'U', 'D') THEN 'op_unrecognised' END
       ), x -> x IS NOT NULL) AS _reject_reasons
FROM stg_erp_sales_order_header;

CREATE OR REPLACE TEMP VIEW so_batch_rejected AS
SELECT 'erp_sales_order_header' AS feed, order_number AS record_key,
       filter(array(
         CASE WHEN order_number IS NULL THEN 'key_missing' END,
         CASE WHEN to_timestamp_ntz(__op_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'") IS NULL THEN 'op_ts_unparseable' END,
         CASE WHEN __op IS NULL OR __op NOT IN ('I', 'U', 'D') THEN 'op_unrecognised' END
       ), x -> x IS NOT NULL) AS _reject_reasons,
       to_json(struct(order_number, __op, __op_ts, __seq, order_status, order_date)) AS record,
       _source_file, _source_row, '${run_id}' AS _updated_run_id
FROM batch_erp_sales_order_header;

CREATE TABLE IF NOT EXISTS silver.sales_order_rejected USING DELTA LOCATION '${lake}/silver/sales_order_rejected' AS
SELECT * FROM so_batch_rejected WHERE false;

MERGE INTO silver.sales_order_rejected t
USING (SELECT * FROM so_batch_rejected WHERE size(_reject_reasons) > 0) s
ON t._source_file = s._source_file AND t._source_row = s._source_row
WHEN NOT MATCHED THEN INSERT *;

CREATE OR REPLACE TEMP VIEW so_state AS
WITH touched AS (
  SELECT DISTINCT order_number FROM batch_erp_sales_order_header WHERE order_number IS NOT NULL
),
ordered AS (
  SELECT c.*,
         max(CASE WHEN __op = 'D' THEN 1 ELSE 0 END) OVER (PARTITION BY order_number) AS has_delete,
         max(CASE WHEN __op = 'D' THEN extract_date END) OVER (PARTITION BY order_number) AS delete_extract_date,
         min(CASE WHEN order_status = 'DISPATCHED' AND __op <> 'D' THEN op_ts_utc END)
           OVER (PARTITION BY order_number) AS first_dispatched_utc,
         count(*) OVER (PARTITION BY order_number) AS cdc_records
  FROM so_cdc c LEFT SEMI JOIN touched t ON c.order_number = t.order_number
  WHERE size(c._reject_reasons) = 0
),
ranked AS (
  SELECT *, row_number() OVER (PARTITION BY order_number ORDER BY op_ts_utc DESC, __seq DESC) AS rn
  FROM ordered WHERE __op <> 'D'
),
-- An order whose every record is a delete still has to replace its old state.
deleted_only AS (
  SELECT order_number, max(extract_date) AS delete_extract_date, count(*) AS cdc_records
  FROM ordered GROUP BY order_number HAVING max(CASE WHEN __op <> 'D' THEN 1 ELSE 0 END) = 0
),
state AS (
  SELECT order_number, outlet_code, warehouse_code, route_code,
         to_date(order_date) AS order_date,
         to_date(requested_delivery_date) AS requested_delivery_date,
         order_status, CAST(line_count AS INT) AS line_count,
         CAST(order_value_gross AS DECIMAL(18,2)) AS order_value_gross,
         CAST(discount_amount AS DECIMAL(18,2)) AS discount_amount,
         CAST(tax_amount AS DECIMAL(18,2)) AS tax_amount,
         source_system,
         CAST(has_delete AS BOOLEAN) AS is_deleted,
         to_date(delete_extract_date) AS deleted_in_extract,
         first_dispatched_utc + INTERVAL 5 HOURS 30 MINUTES AS first_dispatched_ist,
         op_ts_utc + INTERVAL 5 HOURS 30 MINUTES AS last_change_ist,
         cdc_records, __seq AS seq,
         filter(array(CASE WHEN order_date IS NOT NULL AND to_date(order_date) IS NULL THEN 'order_date_unparseable' END,
                      CASE WHEN order_date IS NULL THEN 'order_date_missing' END), x -> x IS NOT NULL) AS _blocking,
         filter(array(CASE WHEN outlet_code IS NULL THEN 'outlet_missing' END,
                      CASE WHEN warehouse_code IS NULL THEN 'warehouse_missing' END,
                      CASE WHEN order_value_gross IS NULL THEN 'order_value_missing' END,
                      CASE WHEN source_system IS NULL THEN 'source_system_missing' END,
                      CASE WHEN requested_delivery_date IS NOT NULL AND to_date(requested_delivery_date) IS NULL
                           THEN 'requested_delivery_date_unparseable' END,
                      CASE WHEN _rescued_data IS NOT NULL THEN 'value_rescued_from_type_conflict' END),
                x -> x IS NOT NULL) AS _warnings,
         _source_file, _source_row
  FROM ranked WHERE rn = 1
)
SELECT order_number, outlet_code, warehouse_code, route_code, order_date, requested_delivery_date,
       order_status, line_count, order_value_gross, discount_amount, tax_amount, source_system,
       is_deleted, deleted_in_extract, first_dispatched_ist, last_change_ist, cdc_records, seq,
       concat(_blocking, _warnings) AS _dq_issues,
       CASE WHEN size(_blocking) > 0 THEN 'QUARANTINED' WHEN size(_warnings) > 0 THEN 'WARN' ELSE 'OK' END AS _dq_status,
       _source_file, _source_row, '${run_id}' AS _updated_run_id
FROM state
UNION ALL
SELECT order_number, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
       TRUE, to_date(delete_extract_date), NULL, NULL, cdc_records, NULL,
       array('deleted_without_live_record'), 'WARN', NULL, NULL, '${run_id}'
FROM deleted_only;

CREATE TABLE IF NOT EXISTS silver.sales_order USING DELTA LOCATION '${lake}/silver/sales_order' AS
SELECT * FROM so_state WHERE false;

MERGE INTO silver.sales_order t USING so_state s ON t.order_number = s.order_number
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
