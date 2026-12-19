-- Reconciliation to the published Finance weekly report.
--
-- "Reconcile" here means: explain every rupee of difference between what the
-- board sees and the governed number, step by step, rather than tuning the
-- pipeline until it reproduces the report. Each step changes one thing:
--
--   published            the CSV the board receives
--   A legacy_replay      raw POS, no dedup, week by INGEST date, till channel
--                        (our best reading of what the nightly script did)
--   B deduplicated       A with collector duplicates removed
--   Q valid              B without the rows silver quarantined
--   C event_dated        Q re-weeked by the IST business date of the sale
--   D governed           C with channel = ERP point-in-time classification
--
--   duplicate_effect = A - B, quarantine_effect = B - Q, timing_effect = Q - C,
--   channel_effect = C - D
--   unexplained      = published - A  (what the feeds cannot account for)

CREATE OR REPLACE TABLE gold.finance_weekly_reconciliation USING DELTA LOCATION '${lake}/gold/finance_weekly_reconciliation' AS
WITH raw AS (
  SELECT channel AS till_channel, to_date(ingest_date) AS ingest_date,
         quantity_units AS qty, quantity_units * unit_price AS gross, basket_id
  FROM stg_pos_transactions
),
a AS (
  SELECT d.report_week_ending AS week_ending, r.till_channel AS channel,
         sum(r.gross) AS gross, sum(r.qty) AS units, count(DISTINCT r.basket_id) AS baskets
  FROM raw r JOIN silver.dim_date d ON d.calendar_date = r.ingest_date GROUP BY 1, 2
),
b AS (
  SELECT d.report_week_ending AS week_ending, s.till_channel AS channel,
         sum(s.gross_amount) AS gross, sum(s.qty_sold) AS units, count(DISTINCT s.basket_id) AS baskets
  FROM silver.pos_sales_line s JOIN silver.dim_date d ON d.calendar_date = s.ingest_date GROUP BY 1, 2
),
q AS (
  SELECT d.report_week_ending AS week_ending, s.till_channel AS channel, sum(s.gross_amount) AS gross
  FROM silver.pos_sales_line s JOIN silver.dim_date d ON d.calendar_date = s.ingest_date
  WHERE s._dq_status <> 'QUARANTINED' GROUP BY 1, 2
),
c AS (
  SELECT report_week_ending AS week_ending, till_channel AS channel,
         sum(gross_amount) AS gross, sum(qty_sold) AS units, count(DISTINCT basket_id) AS baskets
  FROM gold.fct_sales_line GROUP BY 1, 2
),
g AS (
  SELECT report_week_ending AS week_ending, channel,
         sum(gross_amount) AS gross, sum(qty_sold) AS units, count(DISTINCT basket_id) AS baskets
  FROM gold.fct_sales_line GROUP BY 1, 2
),
keys AS (
  SELECT week_ending, channel FROM silver.legacy_finance_weekly
  UNION SELECT week_ending, channel FROM g
)
SELECT
  k.week_ending, k.channel,
  (k.week_ending = DATE'2025-01-01') AS is_partial_week,
  p.gross_sales_inr                       AS published_gross,
  CAST(a.gross AS DECIMAL(18,2))          AS legacy_replay_gross,
  CAST(b.gross AS DECIMAL(18,2))          AS dedup_gross,
  CAST(q.gross AS DECIMAL(18,2))          AS valid_gross,
  CAST(c.gross AS DECIMAL(18,2))          AS event_dated_gross,
  CAST(g.gross AS DECIMAL(18,2))          AS governed_gross,
  CAST(a.gross - b.gross AS DECIMAL(18,2)) AS duplicate_effect,
  CAST(b.gross - q.gross AS DECIMAL(18,2)) AS quarantine_effect,
  CAST(q.gross - c.gross AS DECIMAL(18,2)) AS timing_effect,
  CAST(c.gross - g.gross AS DECIMAL(18,2)) AS channel_effect,
  CAST(p.gross_sales_inr - a.gross AS DECIMAL(18,2)) AS unexplained_vs_feeds,
  CAST(p.gross_sales_inr - g.gross AS DECIMAL(18,2)) AS published_minus_governed,
  round((p.gross_sales_inr - g.gross) / g.gross * 100, 2) AS published_vs_governed_pct,
  p.units_sold AS published_units, a.units AS legacy_replay_units, g.units AS governed_units,
  p.basket_count AS published_baskets, a.baskets AS legacy_replay_baskets, g.baskets AS governed_baskets
FROM keys k
LEFT JOIN silver.legacy_finance_weekly p ON p.week_ending = k.week_ending AND p.channel = k.channel
LEFT JOIN a ON a.week_ending = k.week_ending AND a.channel = k.channel
LEFT JOIN b ON b.week_ending = k.week_ending AND b.channel = k.channel
LEFT JOIN q ON q.week_ending = k.week_ending AND q.channel = k.channel
LEFT JOIN c ON c.week_ending = k.week_ending AND c.channel = k.channel
LEFT JOIN g ON g.week_ending = k.week_ending AND g.channel = k.channel;
