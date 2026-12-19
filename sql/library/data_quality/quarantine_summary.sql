-- title: Rows quarantined, rejected or flagged in silver, by reason
-- kpis: data_gap_days
-- answers: Which rows were kept out of gold and why, and which were kept with a warning
-- QUARANTINED rows stay in silver (with _dq_issues) but are left out of gold.
-- REJECTED are ERP change records that could not be applied. WARN rows are in gold.
SELECT table_name, row_status, issue, rows, example_source_file, example_source_row
FROM ops.quarantine_summary
ORDER BY CASE row_status WHEN 'QUARANTINED' THEN 0 WHEN 'REJECTED' THEN 1 ELSE 2 END, table_name, rows DESC
