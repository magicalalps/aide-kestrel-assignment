-- title: Till channel vs ERP channel: how much sales move
-- kpis: gross_sales
-- answers: Why do channel totals differ between the till and the ERP classification
-- param: fiscal_quarter | fiscal_quarter | | Blank = all periods
SELECT till_channel, channel AS erp_channel_at_sale,
       count(*) AS sale_lines, round(sum(gross_amount) / 1e7, 3) AS gross_crore
FROM gold.fct_sales_line
WHERE ({{fiscal_quarter}} IS NULL OR fiscal_year_quarter = {{fiscal_quarter}})
GROUP BY 1, 2 ORDER BY 1, 2
