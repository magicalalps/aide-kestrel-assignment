-- title: Order value by source system, reported and comparable
-- kpis: order_value_reported, order_value_comparable, order_count
-- answers: Order value by source system, and whether the three sources are comparable
-- param: fiscal_quarter | fiscal_quarter | | Blank = all periods
-- PARTNER_API gross includes an estimated freight uplift (see order_source_profile).
-- Compare sources on the comparable column; the reported column is what the ERP says.
SELECT o.source_system,
       count(*) AS orders,
       round(sum(o.order_value_gross_reported) / 1e7, 3)   AS order_value_reported_crore,
       round(sum(o.order_value_gross_comparable) / 1e7, 3) AS order_value_comparable_crore,
       round(avg(o.order_value_gross_reported), 0)        AS avg_order_reported,
       round(avg(o.order_value_gross_comparable), 0)      AS avg_order_comparable,
       round(avg(o.tax_amount), 0)                        AS avg_tax,
       max(p.gross_ratio_to_other_sources)                AS gross_ratio_to_other_sources,
       max(p.tax_ratio_to_other_sources)                  AS tax_ratio_to_other_sources
FROM gold.fct_order o JOIN gold.order_source_profile p USING (source_system)
WHERE ({{fiscal_quarter}} IS NULL OR o.fiscal_year_quarter = {{fiscal_quarter}})
GROUP BY o.source_system ORDER BY o.source_system
