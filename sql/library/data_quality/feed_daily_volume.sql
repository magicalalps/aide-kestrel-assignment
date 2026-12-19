-- title: Daily row volume for a feed, with baseline
-- kpis: data_gap_days
-- answers: How much data did each feed deliver per day
-- param: feed | code | reefer_telemetry | pos_transactions, reefer_telemetry, wms_scan_events, erp_sales_order_header
-- param: from_date | date | 2026-02-01 | First date
-- param: to_date | date | 2026-02-28 | Last date
SELECT volume_date, feed, row_count, trailing_median, ratio_to_baseline, volume_status
FROM ops.feed_daily_volume
WHERE feed = {{feed}} AND scope = 'feed' AND volume_date BETWEEN {{from_date}} AND {{to_date}}
ORDER BY volume_date
