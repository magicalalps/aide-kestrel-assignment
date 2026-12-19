-- title: Units sold in eaches for a month, by channel and category
-- kpis: units_sold_eaches
-- answers: Units sold last month, in eaches
-- param: month | month | | Calendar month YYYY-MM. Blank = last complete month in the data.
-- units_assumed_eaches is the part where the feed carried no UOM (before 2025-10-01) and
-- eaches were assumed; it is zero for months after the schema change.
WITH target AS (
  SELECT coalesce({{month}},
    (SELECT max(calendar_month) FROM gold.dim_date GROUP BY calendar_month
       HAVING max(calendar_date) <= (SELECT max(business_date) FROM gold.fct_sales_line)
       ORDER BY 1 DESC LIMIT 1)) AS m
)
SELECT calendar_month, channel, category,
       sum(units_eaches)  AS units_eaches,
       sum(qty_sold)      AS qty_as_sold,
       sum(CASE WHEN uom = 'CS' THEN qty_sold ELSE 0 END) AS qty_sold_in_cases,
       sum(CASE WHEN uom_source = 'assumed_EA_missing_uom' THEN units_eaches ELSE 0 END) AS units_assumed_eaches,
       sum(CASE WHEN eaches_conversion_source = 'product_master_fallback' THEN units_eaches ELSE 0 END) AS units_converted_via_fallback
FROM gold.fct_sales_line
WHERE calendar_month = (SELECT m FROM target)
GROUP BY ROLLUP (calendar_month, channel, category)
HAVING calendar_month IS NOT NULL
ORDER BY channel NULLS FIRST, category NULLS FIRST
