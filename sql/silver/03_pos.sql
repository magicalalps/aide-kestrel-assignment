-- Point of sale lines: one row per real sale line.
--
--  * Dedup: the partner collector is at-least-once (KP-3104). (txn_id,
--    txn_line_no) is the line key; every duplicate we have observed is a
--    byte-identical copy, so we keep the first copy and record how many arrived.
--  * Schema drift (KP-3119): from ingest 2025-10-01 `qty` became
--    `quantity_units` and `uom`, `loyalty_id` appeared. Before the drift there
--    is no unit of measure at all; we assume eaches and flag it (uom_source).
--  * Time: event_ts is UTC (sales fall 00:30-17:30 UTC = 06:00-23:00 IST). The
--    business date is the IST calendar date of the sale. IST has no daylight
--    saving, so a fixed +05:30 is exact and independent of session timezone.
--  * Late arrival: ingest_date is when the file landed, kept for reconciliation.
--  * Eaches: case lines are converted with the UOM table, falling back to
--    product_master.case_pack for the ~4% of SKUs the table is missing (the two
--    agree on every SKU present in both).

CREATE OR REPLACE TABLE silver.pos_sales_line USING DELTA LOCATION '${lake}/silver/pos_sales_line'
PARTITIONED BY (business_month) AS
WITH src AS (
  SELECT *,
         coalesce(qty, quantity_units) AS qty_sold,
         row_number() OVER (PARTITION BY txn_id, txn_line_no
                            ORDER BY ingest_date, _source_file, _source_row) AS copy_no,
         count(*)     OVER (PARTITION BY txn_id, txn_line_no) AS copies_received
  FROM bronze.pos_transactions
),
typed AS (
  SELECT s.*,
         to_timestamp_ntz(event_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'") AS event_ts_utc
  FROM src s WHERE copy_no = 1
)
SELECT
  t.txn_id, CAST(t.txn_line_no AS INT) AS txn_line_no, t.basket_id,
  t.outlet_code, t.channel AS till_channel, t.sku_code,
  t.event_ts_utc,
  t.event_ts_utc + INTERVAL 5 HOURS 30 MINUTES                  AS event_ts_ist,
  to_date(t.event_ts_utc + INTERVAL 5 HOURS 30 MINUTES)         AS business_date,
  date_format(t.event_ts_utc + INTERVAL 5 HOURS 30 MINUTES, 'yyyy-MM') AS business_month,
  to_date(t.ingest_date)                                        AS ingest_date,
  datediff(to_date(t.ingest_date), to_date(t.event_ts_utc + INTERVAL 5 HOURS 30 MINUTES)) AS days_late,
  CAST(t.qty_sold AS INT)                                       AS qty_sold,
  coalesce(t.uom, 'EA')                                         AS uom,
  CASE WHEN t.uom IS NULL THEN 'assumed_EA_pre_drift' ELSE 'feed' END AS uom_source,
  CASE WHEN coalesce(t.uom, 'EA') = 'EA' THEN 1
       ELSE coalesce(u.eaches_per_case, p.case_pack) END        AS eaches_per_uom,
  CASE WHEN coalesce(t.uom, 'EA') = 'EA' THEN 'n/a'
       WHEN u.eaches_per_case IS NOT NULL THEN 'uom_table'
       WHEN p.case_pack IS NOT NULL THEN 'product_master_fallback'
       ELSE 'unconvertible' END                                 AS eaches_conversion_source,
  CAST(t.qty_sold * CASE WHEN coalesce(t.uom, 'EA') = 'EA' THEN 1
                         ELSE coalesce(u.eaches_per_case, p.case_pack) END AS BIGINT) AS units_eaches,
  CAST(t.unit_price AS DECIMAL(18,2))                           AS unit_price,
  CAST(t.qty_sold * t.unit_price AS DECIMAL(18,2))              AS gross_amount,
  CAST(t.discount_amount AS DECIMAL(18,2))                      AS discount_amount,
  CAST(t.qty_sold * t.unit_price - t.discount_amount AS DECIMAL(18,2)) AS net_amount,
  CAST(t.tax_amount AS DECIMAL(18,2))                           AS tax_amount,
  t.payment_mode, CAST(t.till_id AS INT) AS till_id, t.cashier_id, t.promo_code, t.loyalty_id,
  t.source_file, CAST(t.copies_received AS INT) AS copies_received,
  t._source_file, t._source_row
FROM typed t
LEFT JOIN silver.uom_conversion u ON u.sku_code = t.sku_code
LEFT JOIN silver.product p        ON p.sku_code = t.sku_code;
