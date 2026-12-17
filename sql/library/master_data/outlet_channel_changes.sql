-- title: Outlets that changed channel classification, and when
-- kpis: outlet_channel_changes
-- answers: Which outlets changed channel classification during the period, and when
-- param: from_date | date | 2025-01-01 | First change date
-- param: to_date | date | 2026-06-30 | Last change date
-- param: limit | int | 500 | Rows
SELECT c.outlet_code, o.outlet_name, c.channel_from, c.channel_to, c.changed_at_ist,
       count(*) OVER (PARTITION BY c.outlet_code) AS changes_for_outlet_in_period,
       o.channel AS current_channel, o.is_deleted
FROM gold.outlet_channel_change c
JOIN gold.dim_outlet o USING (outlet_code)
WHERE c.changed_on BETWEEN {{from_date}} AND {{to_date}}
ORDER BY c.changed_at_ist
LIMIT {{limit}}
