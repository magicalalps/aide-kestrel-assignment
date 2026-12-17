-- title: Gross and net sales by channel for a fiscal quarter
-- kpis: gross_sales, net_sales, basket_count
-- answers: Gross sales by channel for the last complete fiscal quarter
-- param: fiscal_quarter | fiscal_quarter | | Fiscal quarter such as FY26-Q4. Blank = last complete quarter in the data.
-- Channel is the ERP classification at the time of sale. Business date is IST.
WITH bounds AS (
  SELECT max(business_date) AS last_sale FROM gold.fct_sales_line
),
complete_quarters AS (
  SELECT fiscal_year_quarter FROM gold.dim_date
  GROUP BY fiscal_year_quarter
  HAVING max(calendar_date) <= (SELECT last_sale FROM bounds)
),
target AS (
  SELECT coalesce({{fiscal_quarter}}, (SELECT max(fiscal_year_quarter) FROM complete_quarters)) AS fyq
)
SELECT s.fiscal_year_quarter,
       s.channel,
       round(sum(s.gross_amount), 2)                         AS gross_sales_inr,
       round(sum(s.net_amount), 2)                           AS net_sales_inr,
       round(sum(s.gross_amount) / 1e7, 2)                   AS gross_sales_crore,
       count(DISTINCT s.basket_id)                           AS baskets,
       count(*)                                              AS sale_lines,
       round(100 * sum(s.gross_amount) / sum(sum(s.gross_amount)) OVER (), 1) AS share_of_gross_pct
FROM gold.fct_sales_line s
WHERE s.fiscal_year_quarter = (SELECT fyq FROM target)
GROUP BY s.fiscal_year_quarter, s.channel
ORDER BY gross_sales_inr DESC
