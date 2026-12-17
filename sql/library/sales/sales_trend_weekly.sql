-- title: Weekly gross and net sales trend by channel
-- kpis: gross_sales, net_sales, units_sold_eaches
-- answers: How are sales trending week on week
-- param: from_date | date | 2025-01-01 | First business date
-- param: to_date | date | 2026-06-30 | Last business date
SELECT report_week_ending, channel,
       round(sum(gross_sales), 2) AS gross_sales_inr,
       round(sum(net_sales), 2)   AS net_sales_inr,
       sum(units_eaches)          AS units_eaches,
       sum(sale_lines)            AS sale_lines
FROM gold.agg_sales_daily
WHERE business_date BETWEEN {{from_date}} AND {{to_date}}
GROUP BY report_week_ending, channel
ORDER BY report_week_ending, channel
