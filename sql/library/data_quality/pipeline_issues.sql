-- title: Problems the last pipeline run found and how it handled them
-- kpis: data_gap_days
-- answers: What went wrong in the last run, what was quarantined, rescued, mapped or skipped, and did the run carry on
-- param: severity | code | | ERROR, WARN or INFO. Blank = all.
-- The pipeline does not stop on bad data: every file, column or row it could
-- not use as-is is reported here with the action taken.
SELECT stage, severity, issue, coalesce(feed, object) AS feed_or_object, column_name, rows_affected, action, detail
FROM ops.pipeline_issues
WHERE run_id = (SELECT max(run_id) FROM ops.pipeline_issues)
  AND ({{severity}} IS NULL OR severity = {{severity}})
ORDER BY CASE severity WHEN 'ERROR' THEN 0 WHEN 'WARN' THEN 1 ELSE 2 END, stage, issue
