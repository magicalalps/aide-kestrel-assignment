-- title: Finance weekly report reconciliation, week by week
-- kpis: legacy_report_variance
-- answers: Which weeks and channels differ most from the published report
-- param: channel | channel | | GT, MT, HORECA or ECOM. Blank = all.
-- param: limit | int | 200 | Rows to return
SELECT week_ending, channel, is_partial_week,
       published_gross, legacy_replay_gross, duplicate_effect, timing_effect, channel_effect,
       governed_gross, unexplained_vs_feeds, published_vs_governed_pct,
       published_units, governed_units, published_baskets, governed_baskets
FROM gold.finance_weekly_reconciliation
WHERE ({{channel}} IS NULL OR channel = {{channel}})
ORDER BY week_ending, channel
LIMIT {{limit}}
