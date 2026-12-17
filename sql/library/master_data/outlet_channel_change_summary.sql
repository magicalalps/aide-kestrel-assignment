-- title: Channel reclassification summary (from -> to)
-- kpis: outlet_channel_changes
-- answers: How many outlets moved between channels
-- param: from_date | date | 2025-01-01 | First change date
-- param: to_date | date | 2026-06-30 | Last change date
SELECT channel_from, channel_to, count(*) AS changes, count(DISTINCT outlet_code) AS outlets
FROM gold.outlet_channel_change
WHERE changed_on BETWEEN {{from_date}} AND {{to_date}}
GROUP BY 1, 2 ORDER BY changes DESC
