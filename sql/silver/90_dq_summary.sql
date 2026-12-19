-- Row-level data quality, summarised: how many rows of each silver table carry
-- each issue, and whether the row was quarantined (kept in silver, left out of
-- gold), rejected (a CDC record that could not be applied) or only flagged.
-- One example source file and row per issue, to start an investigation from.

CREATE OR REPLACE TABLE ops.quarantine_summary USING DELTA LOCATION '${lake}/ops/quarantine_summary' AS
WITH flagged AS (
  SELECT 'silver.pos_sales_line' AS table_name, _dq_status AS row_status, _dq_issues, _source_file, _source_row
  FROM silver.pos_sales_line WHERE _dq_status <> 'OK'
  UNION ALL
  SELECT 'silver.telemetry_reading', _dq_status, _dq_issues, _source_file, _source_row
  FROM silver.telemetry_reading WHERE _dq_status <> 'OK'
  UNION ALL
  SELECT 'silver.wms_scan', _dq_status, _dq_issues, _source_file, _source_row
  FROM silver.wms_scan WHERE _dq_status <> 'OK'
  UNION ALL
  SELECT 'silver.sales_order', _dq_status, _dq_issues, _source_file, _source_row
  FROM silver.sales_order WHERE _dq_status <> 'OK'
  UNION ALL
  SELECT 'silver.sales_order_rejected', 'REJECTED', _reject_reasons, _source_file, _source_row
  FROM silver.sales_order_rejected
  UNION ALL
  SELECT 'silver.erp_master_rejected', 'REJECTED', _reject_reasons, _source_file, _source_row
  FROM silver.erp_master_rejected
  UNION ALL
  SELECT 'silver.outlet_history', 'WARN', _dq_issues, _source_file, _source_row
  FROM silver.outlet_history WHERE size(_dq_issues) > 0
  UNION ALL
  SELECT 'silver.product', 'WARN', _dq_issues, _source_file, _source_row
  FROM silver.product WHERE size(_dq_issues) > 0
)
SELECT table_name, row_status, issue, count(*) AS rows,
       min_by(_source_file, _source_file) AS example_source_file,
       min_by(_source_row, _source_file) AS example_source_row,
       current_timestamp() AS summarised_at
FROM flagged LATERAL VIEW explode(_dq_issues) x AS issue
GROUP BY table_name, row_status, issue;
