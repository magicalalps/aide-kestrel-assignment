-- Point of sale lines: one row per real sale line. INCREMENTAL.
--
--  * batch_pos_transactions holds only rows loaded since the last build (all
--    rows on a full refresh). New lines are inserted; a copy of a line already
--    in silver only increases copies_received (MERGE on the line key).
--  * Dedup: the partner collector is at-least-once (KP-3104). (txn_id,
--    txn_line_no) is the line key; every duplicate we have observed is a
--    byte-identical copy, so we keep the first copy and count the copies. A copy
--    whose content differs is flagged conflicting_duplicate_copies.
--  * Rows are never dropped. A row that cannot be a governed sale (no key, no
--    readable time, no quantity, price, outlet or SKU) is kept with
--    _dq_status = 'QUARANTINED' and the reasons in _dq_issues; gold leaves it
--    out. Lesser problems are _dq_status = 'WARN' and stay in gold.
--  * Schema drift (KP-3119): from ingest 2025-10-01 `qty` became
--    `quantity_units` and `uom`, `loyalty_id` appeared. Staging maps `qty` onto
--    quantity_units (see ops.column_mapping). Where there is no unit of measure
--    we assume eaches and flag it (uom_source = 'assumed_EA_missing_uom').
--    Unit spellings are normalised (each/pcs -> EA, case/ctn -> CS; CS is a case,
--    not a temperature).
--  * Time: event_ts is UTC (sales fall 00:30-17:30 UTC = 06:00-23:00 IST). The
--    business date is the IST calendar date of the sale. IST has no daylight
--    saving, so a fixed +05:30 is exact and independent of session timezone.
--  * Eaches are converted in gold, where the current UOM table and product
--    master are joined, so a master-data correction reaches every past sale.

CREATE OR REPLACE TEMP VIEW pos_new AS
WITH src AS (
  SELECT b.*,
         CASE WHEN txn_id IS NULL OR txn_line_no IS NULL
              THEN concat('nokey:', _source_file, ':', _source_row)
              ELSE concat(txn_id, '|', txn_line_no) END AS _line_key,
         xxhash64(outlet_code, sku_code, event_ts, quantity_units, unit_price, discount_amount) AS _row_hash
  FROM batch_pos_transactions b
),
ranked AS (
  SELECT *,
         row_number() OVER (PARTITION BY _line_key ORDER BY ingest_date, _source_file, _source_row) AS copy_no,
         count(*) OVER (PARTITION BY _line_key) AS copies,
         size(collect_set(_row_hash) OVER (PARTITION BY _line_key)) AS variants
  FROM src
),
typed AS (
  SELECT r.*,
         coalesce(to_timestamp_ntz(event_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'"),
                  to_timestamp_ntz(event_ts, "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")) AS event_ts_utc,
         ${POS_UOM:uom} AS uom_norm
  FROM ranked r WHERE copy_no = 1
),
flagged AS (
  SELECT t.*,
         filter(array(
           CASE WHEN txn_id IS NULL OR txn_line_no IS NULL THEN 'key_missing' END,
           CASE WHEN event_ts_utc IS NULL THEN 'event_ts_unparseable' END,
           CASE WHEN quantity_units IS NULL THEN 'quantity_missing' END,
           CASE WHEN unit_price IS NULL THEN 'unit_price_missing' END,
           CASE WHEN outlet_code IS NULL THEN 'outlet_missing' END,
           CASE WHEN sku_code IS NULL THEN 'sku_missing' END
         ), x -> x IS NOT NULL) AS _blocking,
         filter(array(
           CASE WHEN uom IS NULL THEN 'uom_missing_assumed_EA' END,
           CASE WHEN uom_norm = 'UNRECOGNISED' THEN 'uom_unrecognised' END,
           CASE WHEN quantity_units <= 0 THEN 'non_positive_quantity' END,
           CASE WHEN discount_amount IS NULL THEN 'discount_missing' END,
           CASE WHEN tax_amount IS NULL THEN 'tax_missing' END,
           CASE WHEN variants > 1 THEN 'conflicting_duplicate_copies' END,
           CASE WHEN _rescued_data IS NOT NULL THEN 'value_rescued_from_type_conflict' END
         ), x -> x IS NOT NULL) AS _warnings
  FROM typed t
)
SELECT
  _line_key, _row_hash,
  txn_id, CAST(txn_line_no AS INT) AS txn_line_no, basket_id,
  outlet_code, channel AS till_channel, sku_code,
  event_ts_utc,
  event_ts_utc + INTERVAL 5 HOURS 30 MINUTES                  AS event_ts_ist,
  to_date(event_ts_utc + INTERVAL 5 HOURS 30 MINUTES)         AS business_date,
  date_format(event_ts_utc + INTERVAL 5 HOURS 30 MINUTES, 'yyyy-MM') AS business_month,
  to_date(ingest_date)                                        AS ingest_date,
  datediff(to_date(ingest_date), to_date(event_ts_utc + INTERVAL 5 HOURS 30 MINUTES)) AS days_late,
  CAST(quantity_units AS INT)                                 AS qty_sold,
  coalesce(uom_norm, 'EA')                                    AS uom,
  uom                                                         AS uom_raw,
  CASE WHEN uom IS NULL THEN 'assumed_EA_missing_uom'
       WHEN uom_norm = 'UNRECOGNISED' THEN 'unrecognised'
       WHEN uom_norm <> uom THEN 'feed_normalised'
       ELSE 'feed' END                                        AS uom_source,
  CAST(unit_price AS DECIMAL(18,2))                           AS unit_price,
  CAST(quantity_units * unit_price AS DECIMAL(18,2))          AS gross_amount,
  CAST(discount_amount AS DECIMAL(18,2))                      AS discount_amount,
  CAST(quantity_units * unit_price - discount_amount AS DECIMAL(18,2)) AS net_amount,
  CAST(tax_amount AS DECIMAL(18,2))                           AS tax_amount,
  payment_mode, CAST(till_id AS INT) AS till_id, cashier_id, promo_code, loyalty_id,
  source_file, CAST(copies AS INT) AS copies_received,
  concat(_blocking, _warnings)                                AS _dq_issues,
  CASE WHEN size(_blocking) > 0 THEN 'QUARANTINED'
       WHEN size(_warnings) > 0 THEN 'WARN' ELSE 'OK' END     AS _dq_status,
  _rescued_data, _source_file, _source_row,
  '${run_id}'                                                 AS _updated_run_id
FROM flagged;

CREATE TABLE IF NOT EXISTS silver.pos_sales_line USING DELTA LOCATION '${lake}/silver/pos_sales_line'
PARTITIONED BY (business_month) AS SELECT * FROM pos_new WHERE false;

MERGE INTO silver.pos_sales_line t USING pos_new s ON t._line_key = s._line_key
WHEN MATCHED THEN UPDATE SET
  copies_received = t.copies_received + s.copies_received,
  _dq_issues = CASE WHEN t._row_hash <> s._row_hash AND NOT array_contains(t._dq_issues, 'conflicting_duplicate_copies')
                    THEN concat(t._dq_issues, array('conflicting_duplicate_copies')) ELSE t._dq_issues END,
  _dq_status = CASE WHEN t._row_hash <> s._row_hash AND t._dq_status = 'OK' THEN 'WARN' ELSE t._dq_status END,
  _updated_run_id = s._updated_run_id
WHEN NOT MATCHED THEN INSERT *;
