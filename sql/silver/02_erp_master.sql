-- ERP master data (outlets, products): slow-moving, re-derived in full every run.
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
--
-- Bad records. A CDC record with no key, an unparseable commit time or an
-- unknown operation cannot be placed in a key's history. It is not applied,
-- and is kept in silver.erp_master_rejected with its reasons.

CREATE OR REPLACE TEMP VIEW outlet_cdc AS
SELECT *,
       to_timestamp_ntz(__op_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'") AS op_ts_utc,
       filter(array(
         CASE WHEN outlet_code IS NULL THEN 'key_missing' END,
         CASE WHEN to_timestamp_ntz(__op_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'") IS NULL THEN 'op_ts_unparseable' END,
         CASE WHEN __op IS NULL OR __op NOT IN ('I', 'U', 'D') THEN 'op_unrecognised' END
       ), x -> x IS NOT NULL) AS _reject_reasons
FROM stg_erp_outlet_master;

CREATE OR REPLACE TEMP VIEW product_cdc AS
SELECT *,
       to_timestamp_ntz(__op_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'") AS op_ts_utc,
       filter(array(
         CASE WHEN sku_code IS NULL THEN 'key_missing' END,
         CASE WHEN to_timestamp_ntz(__op_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'") IS NULL THEN 'op_ts_unparseable' END,
         CASE WHEN __op IS NULL OR __op NOT IN ('I', 'U', 'D') THEN 'op_unrecognised' END
       ), x -> x IS NOT NULL) AS _reject_reasons
FROM stg_erp_product_master;

CREATE OR REPLACE TABLE silver.erp_master_rejected USING DELTA LOCATION '${lake}/silver/erp_master_rejected' AS
SELECT 'erp_outlet_master' AS feed, outlet_code AS record_key, _reject_reasons,
       to_json(struct(outlet_code, __op, __op_ts, __seq, channel, status)) AS record,
       _source_file, _source_row, '${run_id}' AS _updated_run_id
FROM outlet_cdc WHERE size(_reject_reasons) > 0
UNION ALL
SELECT 'erp_product_master', sku_code, _reject_reasons,
       to_json(struct(sku_code, __op, __op_ts, __seq, category, case_pack, status)),
       _source_file, _source_row, '${run_id}'
FROM product_cdc WHERE size(_reject_reasons) > 0;

-- ---------------------------------------------------------------- outlets (SCD2)
CREATE OR REPLACE TABLE silver.outlet_history USING DELTA LOCATION '${lake}/silver/outlet_history' AS
WITH ordered AS (
  SELECT *,
         min(CASE WHEN __op = 'D' THEN op_ts_utc END) OVER (PARTITION BY outlet_code) AS deleted_at_utc
  FROM outlet_cdc WHERE size(_reject_reasons) = 0
),
live AS (   -- drop anything committed after the tombstone, and the tombstone itself
  SELECT * FROM ordered
  WHERE __op <> 'D' AND (deleted_at_utc IS NULL OR op_ts_utc < deleted_at_utc)
),
versioned AS (
  SELECT *,
         row_number() OVER (PARTITION BY outlet_code ORDER BY op_ts_utc, __seq) AS version_no,
         lead(op_ts_utc) OVER (PARTITION BY outlet_code ORDER BY op_ts_utc, __seq) AS next_op_ts_utc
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
  filter(array(CASE WHEN channel IS NULL THEN 'channel_missing' END,
               CASE WHEN warehouse_code IS NULL THEN 'warehouse_missing' END,
               CASE WHEN _rescued_data IS NOT NULL THEN 'value_rescued_from_type_conflict' END),
         x -> x IS NOT NULL)                                                AS _dq_issues,
  _source_file, _source_row
FROM versioned;

-- ---------------------------------------------------------------- products
-- Category, brand, case pack and the chilled flag are needed for every sale,
-- including sales of SKUs later deleted, so we keep the last live version of
-- every SKU and flag the deleted ones rather than dropping them.
CREATE OR REPLACE TABLE silver.product USING DELTA LOCATION '${lake}/silver/product' AS
WITH ordered AS (
  SELECT *, max(CASE WHEN __op = 'D' THEN 1 ELSE 0 END) OVER (PARTITION BY sku_code) AS has_delete
  FROM product_cdc WHERE size(_reject_reasons) = 0
),
ranked AS (
  SELECT *, row_number() OVER (PARTITION BY sku_code ORDER BY op_ts_utc DESC, __seq DESC) AS rn
  FROM ordered WHERE __op <> 'D'
)
SELECT sku_code, product_name, category, brand, CAST(case_pack AS INT) AS case_pack,
       mrp, list_price, gst_rate_pct, CAST(shelf_life_days AS INT) AS shelf_life_days,
       CAST(is_chilled AS BOOLEAN) AS is_chilled, status,
       CAST(has_delete AS BOOLEAN) AS is_deleted,
       op_ts_utc AS last_change_utc, __seq AS seq,
       filter(array(CASE WHEN category IS NULL THEN 'category_missing' END,
                    CASE WHEN case_pack IS NULL OR case_pack <= 0 THEN 'case_pack_missing' END,
                    CASE WHEN _rescued_data IS NOT NULL THEN 'value_rescued_from_type_conflict' END),
              x -> x IS NOT NULL) AS _dq_issues,
       _source_file, _source_row
FROM ranked WHERE rn = 1;
