-- title: Manifest reconciliation: partitions not matching what the ingestion job wrote
-- kpis: data_gap_days
-- answers: Did we receive everything the ingestion job says it sent
SELECT feed, status, count(*) AS partitions, sum(rows_expected) AS rows_expected,
       sum(rows_readable) AS rows_readable, sum(rows_unaccounted) AS rows_unaccounted
FROM ops.manifest_reconciliation GROUP BY 1, 2 ORDER BY 1, 2
