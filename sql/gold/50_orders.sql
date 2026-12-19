-- Sales orders: current state, deletes removed, with a cross-source comparable value.
--
-- Comparability (open Finance ticket). PARTNER_API order_value_gross runs ~8%
-- above the other two sources while its tax and discount do not, which is the
-- signature of freight being included in the gross value. We do not have
-- invoices to prove it, so we (1) estimate the uplift from the data each run,
-- (2) publish the reported value untouched, and (3) publish a separately named
-- comparable value with the estimate removed. Nobody gets the adjusted number
-- by accident.
--
-- Orders silver QUARANTINED (no readable order date) are left out. An order
-- with no source system is kept with an uplift factor of 1 (reported value).
-- fct_order is INCREMENTAL by order_number, unless the uplift estimate moved.

CREATE OR REPLACE TABLE gold.order_source_profile USING DELTA LOCATION '${lake}/gold/order_source_profile' AS
WITH s AS (
  SELECT source_system, count(*) AS orders,
         avg(order_value_gross) AS avg_gross, avg(tax_amount) AS avg_tax, avg(discount_amount) AS avg_discount
  FROM silver.sales_order WHERE NOT is_deleted AND _dq_status <> 'QUARANTINED' GROUP BY 1
),
base AS (
  SELECT sum(avg_gross * orders) / sum(orders) AS gross, sum(avg_tax * orders) / sum(orders) AS tax
  FROM s WHERE source_system <> 'PARTNER_API'
)
SELECT s.source_system, s.orders,
       CAST(s.avg_gross AS DECIMAL(18,2)) AS avg_order_value_gross,
       CAST(s.avg_tax AS DECIMAL(18,2)) AS avg_tax,
       CAST(s.avg_discount AS DECIMAL(18,2)) AS avg_discount,
       round(s.avg_gross / b.gross, 4) AS gross_ratio_to_other_sources,
       round(s.avg_tax / b.tax, 4) AS tax_ratio_to_other_sources,
       CASE WHEN s.source_system = 'PARTNER_API' THEN round(s.avg_gross / b.gross, 4) ELSE 1.0 END
         AS estimated_gross_uplift_factor
FROM s CROSS JOIN base b;

CREATE OR REPLACE TABLE gold.fct_order USING DELTA LOCATION '${lake}/gold/fct_order' AS
SELECT o.order_number, o.order_date, o.requested_delivery_date, o.order_status, o.source_system,
       o.outlet_code, o.warehouse_code, w.region_name, o.line_count,
       o.order_value_gross AS order_value_gross_reported,
       CAST(o.order_value_gross / coalesce(p.estimated_gross_uplift_factor, 1.0) AS DECIMAL(18,2)) AS order_value_gross_comparable,
       coalesce(p.estimated_gross_uplift_factor, 1.0) AS estimated_gross_uplift_factor,
       o.discount_amount, o.tax_amount,
       o.first_dispatched_ist,
       (o.first_dispatched_ist IS NOT NULL) AS has_dispatch_recorded,
       CASE WHEN o.first_dispatched_ist IS NULL THEN NULL
            ELSE to_date(o.first_dispatched_ist) <= o.requested_delivery_date END AS dispatched_on_time,
       d.fiscal_year, d.fiscal_quarter, d.fiscal_year_quarter, d.calendar_month,
       o.cdc_records, o._source_file, o._source_row
FROM silver.sales_order o
LEFT JOIN gold.order_source_profile p ON p.source_system = o.source_system
LEFT JOIN silver.warehouse w ON w.warehouse_code = o.warehouse_code
LEFT JOIN silver.dim_date d ON d.calendar_date = o.order_date
WHERE NOT o.is_deleted AND o._dq_status <> 'QUARANTINED' AND ${scope};

CREATE OR REPLACE TABLE gold.deleted_order USING DELTA LOCATION '${lake}/gold/deleted_order' AS
SELECT order_number, order_date, source_system, order_value_gross, deleted_in_extract, _source_file
FROM silver.sales_order WHERE is_deleted;
