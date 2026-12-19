-- title: Days with missing or partial data, in any feed
-- kpis: data_gap_days
-- answers: Which days are missing data, in any feed, and how would we know without being told
-- Two detectors: (1) volume vs the series' own trailing 28-day median, at feed,
-- gateway and warehouse level; (2) manifest vs what is actually readable.
SELECT gap_date, feed, scope, scope_value, row_count, expected_approx, gap_type, detected_by
FROM ops.data_gaps
ORDER BY gap_date, feed
