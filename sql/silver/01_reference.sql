-- Reference data, typed and conformed.
--
-- Reporting week: the published Finance report labels weeks by a "week_ending"
-- date stepping 7 days from 2025-01-01 (a Wednesday). We adopt Thursday-to-
-- Wednesday weeks so governed numbers line up with the published ones week for
-- week. ISO weeks remain available on dim_date for anyone who wants them.

CREATE OR REPLACE TABLE silver.dim_date USING DELTA LOCATION '${lake}/silver/dim_date' AS
SELECT
  to_date(calendar_date)                                   AS calendar_date,
  fiscal_year,
  fiscal_quarter,
  concat(fiscal_year, '-', fiscal_quarter)                 AS fiscal_year_quarter,
  CAST(fiscal_month_no AS INT)                             AS fiscal_month_no,
  date_format(to_date(calendar_date), 'yyyy-MM')           AS calendar_month,
  CAST(iso_week AS INT)                                    AS iso_week,
  day_of_week,
  CAST(is_weekend AS BOOLEAN)                              AS is_weekend,
  -- next Wednesday on or after the date
  date_add(to_date(calendar_date),
           CAST(pmod(4 - dayofweek(to_date(calendar_date)), 7) AS INT)) AS report_week_ending
FROM bronze.ref_fiscal_calendar;

CREATE OR REPLACE TABLE silver.uom_conversion USING DELTA LOCATION '${lake}/silver/uom_conversion' AS
SELECT sku_code, CAST(eaches_per_case AS INT) AS eaches_per_case, base_uom, case_uom
FROM bronze.ref_uom_conversion;

CREATE OR REPLACE TABLE silver.warehouse USING DELTA LOCATION '${lake}/silver/warehouse' AS
SELECT warehouse_code, warehouse_name, city, region_name, timezone,
       CAST(chilled_capacity_pallets AS INT) AS chilled_capacity_pallets
FROM bronze.ref_warehouse_master;

CREATE OR REPLACE TABLE silver.carrier USING DELTA LOCATION '${lake}/silver/carrier' AS
SELECT carrier_id, carrier_name, mode, CAST(sla_hours AS INT) AS sla_hours,
       CAST(rate_per_km AS DOUBLE) AS rate_per_km
FROM bronze.ref_carrier_master;

CREATE OR REPLACE TABLE silver.legacy_finance_weekly USING DELTA LOCATION '${lake}/silver/legacy_finance_weekly' AS
SELECT to_date(week_ending) AS week_ending, channel,
       CAST(gross_sales_inr AS DECIMAL(18,2)) AS gross_sales_inr,
       CAST(units_sold AS BIGINT) AS units_sold,
       CAST(basket_count AS BIGINT) AS basket_count,
       prepared_by, note
FROM bronze.ref_legacy_finance_weekly_report;
