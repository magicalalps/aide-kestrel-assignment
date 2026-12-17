-- Conformed dimensions. Everything a business user joins to lives here.

CREATE OR REPLACE TABLE gold.dim_date USING DELTA LOCATION '${lake}/gold/dim_date' AS
SELECT * FROM silver.dim_date;

CREATE OR REPLACE TABLE gold.dim_warehouse USING DELTA LOCATION '${lake}/gold/dim_warehouse' AS
SELECT * FROM silver.warehouse;

CREATE OR REPLACE TABLE gold.dim_product USING DELTA LOCATION '${lake}/gold/dim_product' AS
SELECT p.sku_code, p.product_name, p.category, p.brand, p.case_pack, p.mrp, p.list_price,
       p.gst_rate_pct, p.shelf_life_days, p.is_chilled, p.is_deleted,
       u.eaches_per_case AS uom_table_eaches_per_case,
       (u.sku_code IS NULL) AS missing_from_uom_table
FROM silver.product p LEFT JOIN silver.uom_conversion u USING (sku_code);

-- Outlet attributes as they were at any point in time (KP-3155).
CREATE OR REPLACE TABLE gold.dim_outlet_history USING DELTA LOCATION '${lake}/gold/dim_outlet_history' AS
SELECT h.outlet_code, h.version_no, h.outlet_name, h.channel, h.outlet_format, h.city,
       h.route_code, h.warehouse_code, w.region_name, h.credit_limit, h.credit_terms_days, h.status,
       h.valid_from_ist, h.valid_to_ist, h.is_current, h.is_last_before_delete, h.deleted_at_ist
FROM silver.outlet_history h LEFT JOIN silver.warehouse w USING (warehouse_code);

CREATE OR REPLACE TABLE gold.dim_outlet USING DELTA LOCATION '${lake}/gold/dim_outlet' AS
SELECT outlet_code, outlet_name, channel, outlet_format, city, route_code, warehouse_code,
       region_name, credit_limit, credit_terms_days, status,
       (deleted_at_ist IS NOT NULL) AS is_deleted, deleted_at_ist
FROM gold.dim_outlet_history
WHERE is_current OR is_last_before_delete;

-- Every channel reclassification, one row per change.
CREATE OR REPLACE TABLE gold.outlet_channel_change USING DELTA LOCATION '${lake}/gold/outlet_channel_change' AS
WITH h AS (
  SELECT outlet_code, version_no, channel, valid_from_ist,
         lag(channel) OVER (PARTITION BY outlet_code ORDER BY version_no) AS prev_channel
  FROM gold.dim_outlet_history
)
SELECT outlet_code, prev_channel AS channel_from, channel AS channel_to,
       valid_from_ist AS changed_at_ist, to_date(valid_from_ist) AS changed_on, version_no
FROM h WHERE prev_channel IS NOT NULL AND prev_channel <> channel;
