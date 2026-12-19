-- title: What the last run did, table by table (full or incremental)
-- kpis: data_gap_days
-- answers: Which tables were loaded incrementally or rebuilt in full in the last run, and why
SELECT stage, object, mode, status, rows, seconds, detail
FROM ops.run_log
WHERE run_id = (SELECT max(run_id) FROM ops.run_log)
ORDER BY logged_at
