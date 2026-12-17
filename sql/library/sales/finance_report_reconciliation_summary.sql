-- title: Published Finance weekly report vs governed sales, explained
-- kpis: gross_sales, legacy_report_variance
-- answers: How does gross sales compare with the published Finance weekly report, and why does it differ
-- param: from_week | date | 2025-01-08 | First week_ending to include (Wednesday)
-- param: to_week | date | 2026-06-24 | Last week_ending to include (Wednesday)
-- Bridge: published -> legacy replay -> -duplicates -> -timing -> -channel = governed.
-- "unexplained" is the part of the published figure the raw feeds cannot reproduce.
SELECT channel,
       count(*)                                       AS weeks,
       round(sum(published_gross) / 1e7, 3)           AS published_crore,
       round(sum(legacy_replay_gross) / 1e7, 3)       AS legacy_logic_replayed_crore,
       round(sum(duplicate_effect) / 1e7, 3)          AS less_duplicates_crore,
       round(sum(timing_effect) / 1e7, 3)             AS less_ingest_vs_sale_date_crore,
       round(sum(channel_effect) / 1e7, 3)            AS less_channel_reclassification_crore,
       round(sum(governed_gross) / 1e7, 3)            AS governed_crore,
       round(sum(unexplained_vs_feeds) / 1e7, 3)      AS published_not_reproducible_crore,
       round(100 * (sum(published_gross) - sum(governed_gross)) / sum(governed_gross), 1) AS published_vs_governed_pct,
       round(avg(abs(published_vs_governed_pct)), 1)  AS mean_abs_weekly_variance_pct
FROM gold.finance_weekly_reconciliation
WHERE week_ending BETWEEN {{from_week}} AND {{to_week}}
  AND published_gross IS NOT NULL
GROUP BY ROLLUP (channel)
ORDER BY channel NULLS LAST
