-- Governed sales fact: one row per real POS line.
--
-- Channel. Two candidates exist and they disagree:
--   till_channel   as typed at the partner's till, frozen at the time of sale
--   channel        the ERP outlet master's classification *as of the sale time*
-- Channel is a commercial classification owned by the ERP, and Finance reports
-- by it, so the governed `channel` is the ERP value at the time of the sale
-- (point-in-time, SCD2). till_channel is kept for comparison and reconciliation.
-- A sale at an outlet that had already been deleted in the ERP takes the
-- outlet's last live classification and is flagged.
--
-- Rows silver QUARANTINED are left out; rows it flagged WARN stay, with their
-- reasons in dq_issues. Eaches are converted here, from the current UOM table
-- and product master, so a master-data correction reaches every past sale.
--
-- INCREMENTAL by business_month: ${scope} is TRUE on a full build, and limits
-- the build to the months new silver rows (or changed outlets/products) touch
-- otherwise; those partitions are replaced. See kestrel.pipeline.GOLD_INCREMENTAL.

CREATE OR REPLACE TABLE gold.fct_sales_line USING DELTA LOCATION '${lake}/gold/fct_sales_line'
PARTITIONED BY (business_month) AS
WITH s AS (
  SELECT * FROM silver.pos_sales_line WHERE _dq_status <> 'QUARANTINED' AND ${scope}
),
pit AS (
  SELECT s.*, h.channel AS pit_channel, h.region_name AS pit_region, h.outlet_format AS pit_format,
         h.version_no AS outlet_version
  FROM s
  LEFT JOIN gold.dim_outlet_history h
    ON h.outlet_code = s.outlet_code
   AND s.event_ts_ist >= h.valid_from_ist AND s.event_ts_ist < h.valid_to_ist
)
SELECT
  p.txn_id, p.txn_line_no, p.basket_id, p.outlet_code, p.sku_code,
  p.business_date, p.business_month, p.event_ts_ist, p.ingest_date, p.days_late,
  coalesce(p.pit_channel, o.channel, p.till_channel)       AS channel,
  p.till_channel,
  CASE WHEN p.pit_channel IS NOT NULL THEN 'erp_point_in_time'
       WHEN o.channel IS NOT NULL THEN 'erp_last_known_outlet_deleted'
       ELSE 'till_fallback_outlet_unknown' END              AS channel_basis,
  coalesce(p.pit_region, o.region_name)                    AS region_name,
  coalesce(p.pit_format, o.outlet_format)                  AS outlet_format,
  p.outlet_version,
  pr.category, pr.brand, pr.is_chilled,
  d.fiscal_year, d.fiscal_quarter, d.fiscal_year_quarter, d.fiscal_month_no,
  d.calendar_month, d.report_week_ending,
  p.qty_sold, p.uom, p.uom_source,
  CASE WHEN p.uom = 'EA' THEN 1
       WHEN p.uom = 'CS' THEN coalesce(pr.uom_table_eaches_per_case, pr.case_pack) END AS eaches_per_uom,
  CASE WHEN p.uom = 'EA' THEN 'n/a'
       WHEN p.uom <> 'CS' THEN 'unrecognised_uom'
       WHEN pr.uom_table_eaches_per_case IS NOT NULL THEN 'uom_table'
       WHEN pr.case_pack IS NOT NULL THEN 'product_master_fallback'
       ELSE 'unconvertible' END                             AS eaches_conversion_source,
  CAST(p.qty_sold * CASE WHEN p.uom = 'EA' THEN 1
                         WHEN p.uom = 'CS' THEN coalesce(pr.uom_table_eaches_per_case, pr.case_pack) END
       AS BIGINT)                                           AS units_eaches,
  p.unit_price, p.gross_amount, p.discount_amount, p.net_amount, p.tax_amount,
  p.payment_mode, p.promo_code, p.copies_received,
  p._dq_status AS dq_status, p._dq_issues AS dq_issues,
  p._source_file, p._source_row
FROM pit p
LEFT JOIN gold.dim_outlet o   ON o.outlet_code = p.outlet_code
LEFT JOIN gold.dim_product pr ON pr.sku_code = p.sku_code
LEFT JOIN gold.dim_date d     ON d.calendar_date = p.business_date;

-- Additive daily aggregate for dashboards. Basket counts are NOT here: a basket
-- is a distinct count and does not sum across days or channels; query
-- fct_sales_line for baskets.
-- INCREMENTAL by business_month, following the months fct_sales_line replaced.
CREATE OR REPLACE TABLE gold.agg_sales_daily USING DELTA LOCATION '${lake}/gold/agg_sales_daily'
PARTITIONED BY (business_month) AS
SELECT business_date, business_month, fiscal_year, fiscal_quarter, fiscal_year_quarter, calendar_month,
       report_week_ending, channel, till_channel, region_name, category,
       count(*) AS sale_lines,
       sum(qty_sold) AS qty_sold,
       sum(units_eaches) AS units_eaches,
       sum(CASE WHEN uom_source = 'assumed_EA_missing_uom' THEN units_eaches ELSE 0 END) AS units_eaches_assumed,
       sum(gross_amount) AS gross_sales,
       sum(discount_amount) AS discount_amount,
       sum(net_amount) AS net_sales,
       sum(tax_amount) AS tax_amount
FROM gold.fct_sales_line
WHERE ${scope}
GROUP BY ALL;
