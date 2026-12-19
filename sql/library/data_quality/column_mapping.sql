-- title: Columns arriving under a name the feed contract does not use
-- kpis: data_gap_days
-- answers: Which columns were renamed or unexpected, whether each was used, and on what evidence
SELECT feed, variant_column, variant_type, contract_column, decision, rows_with_variant, evidence
FROM ops.column_mapping
ORDER BY feed, decision, variant_column
