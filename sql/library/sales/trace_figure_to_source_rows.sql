-- title: Trace a sales figure back to the raw rows it came from
-- kpis: gross_sales
-- answers: Show me the rows behind a number; which file and row did this sale come from
-- param: business_date | date | 2026-06-15 | IST business date of the sale
-- param: channel | channel | MT | Governed channel
-- param: outlet_code | code | | Optional outlet filter
-- param: limit | int | 100 | Rows to return
-- Every governed line carries the raw Parquet file and the row index within it.
-- copies_received > 1 means the collector delivered duplicates that were removed.
SELECT txn_id, txn_line_no, outlet_code, sku_code, event_ts_ist, ingest_date, days_late,
       channel, till_channel, channel_basis, qty_sold, uom, units_eaches, unit_price,
       gross_amount, net_amount, copies_received,
       _source_file AS raw_parquet_file, _source_row AS raw_row_index
FROM gold.fct_sales_line
WHERE business_date = {{business_date}}
  AND channel = {{channel}}
  AND ({{outlet_code}} IS NULL OR outlet_code = {{outlet_code}})
ORDER BY gross_amount DESC
LIMIT {{limit}}
