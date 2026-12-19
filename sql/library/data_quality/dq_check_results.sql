-- title: Latest data-quality check results
-- kpis: data_gap_days
-- answers: What is wrong with the data right now
-- param: domain | code | | sales, cold_chain, warehouse, orders, service, master_data, data_health. Blank = all.
SELECT domain, check_name, severity, status, observed, operator, threshold, why
FROM ops.dq_results
WHERE ({{domain}} IS NULL OR domain = {{domain}})
ORDER BY CASE status WHEN 'FAIL' THEN 0 WHEN 'ERROR_RUNNING' THEN 0 ELSE 1 END,
         CASE severity WHEN 'ERROR' THEN 0 WHEN 'WARN' THEN 1 ELSE 2 END, domain, check_name
