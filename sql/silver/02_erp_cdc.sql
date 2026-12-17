-- ERP change data capture -> history and current state.
--
-- Ordering rule. The feed contract says "take the last record per key from the
-- most recent file". That is wrong twice over:
--   1. ~1.6% of records land in a later extract than their commit time, so file
--      order is not commit order. We order by (__op_ts, __seq): commit time,
--      with the capture sequence breaking ties (86 outlet keys have two records
--      at the identical __op_ts).
--   2. Deletes carry the commit time of the original insert, not of the delete
--      (every one of the 2,880 order deletes sorts before that order's own
--      updates). Ordered latest-wins therefore never applies a delete. We treat
--      a delete as terminal: once a key has a D, it is deleted from that point.
--      For outlets, updates that arrive after the delete are ignored and counted
--      by a data-quality check.

-- ---------------------------------------------------------------- outlets (SCD2)
CREATE OR REPLACE TABLE silver.outlet_history USING DELTA LOCATION '${lake}/silver/outlet_history' AS
WITH ordered AS (
  SELECT *,
         to_timestamp_ntz(__op_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'") AS op_ts_utc,
         min(CASE WHEN __op = 'D' THEN to_timestamp_ntz(__op_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'") END)
           OVER (PARTITION BY outlet_code) AS deleted_at_utc
  FROM bronze.erp_outlet_master
),
live AS (   -- drop anything committed after the tombstone, and the tombstone itself
  SELECT * FROM ordered
  WHERE __op <> 'D' AND (deleted_at_utc IS NULL OR op_ts_utc < deleted_at_utc)
),
versioned AS (
  SELECT *,
         row_number() OVER (PARTITION BY outlet_code ORDER BY op_ts_utc, __seq) AS version_no,
         lead(op_ts_utc) OVER (PARTITION BY outlet_code ORDER BY op_ts_utc, __seq) AS next_op_ts_utc,
         lead(__seq)     OVER (PARTITION BY outlet_code ORDER BY op_ts_utc, __seq) AS next_seq
  FROM live
)
SELECT
  outlet_code, version_no, outlet_name, channel, outlet_format, city, route_code, warehouse_code,
  credit_limit, credit_terms_days, gst_number, status,
  -- validity in IST wall clock, half-open [valid_from, valid_to)
  op_ts_utc + INTERVAL 5 HOURS 30 MINUTES                                   AS valid_from_ist,
  coalesce(next_op_ts_utc, deleted_at_utc, TIMESTAMP_NTZ'9999-12-31 00:00:00')
    + CASE WHEN coalesce(next_op_ts_utc, deleted_at_utc) IS NULL THEN INTERVAL 0 HOURS
           ELSE INTERVAL 5 HOURS 30 MINUTES END                             AS valid_to_ist,
  (next_op_ts_utc IS NULL AND deleted_at_utc IS NULL)                       AS is_current,
  (next_op_ts_utc IS NULL AND deleted_at_utc IS NOT NULL)                   AS is_last_before_delete,
  deleted_at_utc + INTERVAL 5 HOURS 30 MINUTES                              AS deleted_at_ist,
  __op AS op, __seq AS seq, extract_date,
  _source_file, _source_row
FROM versioned;

-- ---------------------------------------------------------------- products
-- Category, brand, case pack and the chilled flag are needed for every sale,
-- including sales of SKUs later deleted, so we keep the last live version of
-- every SKU and flag the deleted ones rather than dropping them.
CREATE OR REPLACE TABLE silver.product USING DELTA LOCATION '${lake}/silver/product' AS
WITH ordered AS (
  SELECT *,
         to_timestamp_ntz(__op_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'") AS op_ts_utc,
         max(CASE WHEN __op = 'D' THEN 1 ELSE 0 END) OVER (PARTITION BY sku_code) AS has_delete
  FROM bronze.erp_product_master
),
ranked AS (
  SELECT *, row_number() OVER (PARTITION BY sku_code ORDER BY op_ts_utc DESC, __seq DESC) AS rn
  FROM ordered WHERE __op <> 'D'
)
SELECT sku_code, product_name, category, brand, CAST(case_pack AS INT) AS case_pack,
       mrp, list_price, gst_rate_pct, CAST(shelf_life_days AS INT) AS shelf_life_days,
       CAST(is_chilled AS BOOLEAN) AS is_chilled, status,
       CAST(has_delete AS BOOLEAN) AS is_deleted,
       op_ts_utc AS last_change_utc, __seq AS seq, _source_file, _source_row
FROM ranked WHERE rn = 1;

-- ---------------------------------------------------------------- sales orders
CREATE OR REPLACE TABLE silver.sales_order USING DELTA LOCATION '${lake}/silver/sales_order' AS
WITH ordered AS (
  SELECT *,
         to_timestamp_ntz(__op_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'") AS op_ts_utc,
         max(CASE WHEN __op = 'D' THEN 1 ELSE 0 END) OVER (PARTITION BY order_number) AS has_delete,
         max(CASE WHEN __op = 'D' THEN extract_date END) OVER (PARTITION BY order_number) AS delete_extract_date,
         min(CASE WHEN order_status = 'DISPATCHED' AND __op <> 'D'
                  THEN to_timestamp_ntz(__op_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'") END)
           OVER (PARTITION BY order_number) AS first_dispatched_utc,
         count(*) OVER (PARTITION BY order_number) AS cdc_records
  FROM bronze.erp_sales_order_header
),
ranked AS (
  SELECT *, row_number() OVER (PARTITION BY order_number ORDER BY op_ts_utc DESC, __seq DESC) AS rn
  FROM ordered WHERE __op <> 'D'
)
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
       cdc_records, __seq AS seq, _source_file, _source_row
FROM ranked WHERE rn = 1;
