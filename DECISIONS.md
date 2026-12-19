# Decisions

**Built.** A local Spark + Delta lakehouse (bronze → silver → gold → ops), run end to end by
`uv run kestrel run`. It has 49 data-quality checks, 33 of them before gold is built. There are 17 KPIs in one
catalogue, checked against the code on every run. A 24-query library, a Streamlit app, and **Ask** (Claude over
gold and ops only, behind a read-only SQL guard) all show the SQL they ran. Every gold row traces to its raw
file and row. Why Spark: the same SQL runs on Databricks at 100x, and it also serves the app (a ~15 s first
load, in exchange for one engine and one SQL dialect).

**Not built, deliberately.** Orchestration, alerting, dashboard polish, a semantic layer, and any tuning to
make our numbers match the Finance report. Cold chain by carrier is missing: no join path exists. WMS cycle
time is left unfixed: the data cannot support it.

**Judgements**
- *Reconciling to Finance means explaining, not matching.* The bridge runs: board report → legacy logic
  replayed on the feeds → less duplicates (₹11.4 cr) → less mis-dating → less channel → governed. Even the
  replay misses the board figure by 35–59% a week, so ₹103 cr stays *unexplained*. I did not invent a
  transform to close it.
- *Channel is the ERP's class at the time of sale*, not the till's, because the ERP owns classification. But
  85% of outlets were reclassified, which moves about ₹90 cr out of General Trade. This is the most
  consequential open question; Sales Ops must confirm it before board use. Till channel is kept on every row.
- *Cold chain: "a third" is Fahrenheit read as Celsius.* A trip (device × IST day) breaches on two readings
  above 8 °C within 120 min: **7.1%**. "Any reading" gives 75%, which measures door openings. The rule is
  mine and needs Supply Chain sign-off; all four definitions are published.
- *Weak KPIs are labelled, not hidden.* Dock-to-dispatch is not fit for decisions (125 of 1.13 M cycles are
  plausible). Service level is a dispatch proxy (the ERP never records delivery). PARTNER_API value is shown
  as reported and as comparable (÷1.088). Eaches before Oct 2025 are assumed and flagged.
- *The feed contract is wrong in five places, and the data won:* `temp_unit` is blank on 8% of readings; ERP
  "last record per key" ignores late extracts and timestamp ties; firmware 2.1.4 still runs +7 h; "any
  reading above the band" fails 75% of trips; POS is 51% General Trade, not modern trade and e-commerce.
  Evidence, plus 14 undocumented behaviours: [`docs/FEED_CONTRACT_ERRATA.md`](docs/FEED_CONTRACT_ERRATA.md).
- *Bad data is quarantined and reported, never fatal.* Bad rows stay in silver, flagged, and are left out
  of gold. Drift is judged from evidence: a cast only when no value changes (else rescued as text), a
  rename only when name, type and values agree, a missing temperature unit from the values. The cost: with
  no alerting, a broken feed gives partial gold quietly.
- *Incremental where data moves fast.* Transaction feeds load only new files; gold re-derives only affected
  months or orders. Master data is overwritten when its files change. Incremental matches a full refresh
  row for row.

How each of these works: [`docs/PIPELINE_DESIGN.md`](docs/PIPELINE_DESIGN.md).

**Next two weeks.** (1) Put the channel, excursion-rule and cycle-time questions to their owners; nothing
else moves the numbers as much. (2) Alert on ERROR issues. (3) Databricks: Unity Catalog, a Workflows job,
checks as expectations. (4) An eval set for Ask: 50 questions with reference SQL, scored on every prompt
change.

**What breaks first, and at what volume.** Measured at 10x (103 M rows, 105k files), before incremental
loading: a full build passes every ERROR check in 33 min on a 16 GB laptop; silver's full-history dedup
spills 14 GB. At 100x it spills well past 100 GB: that breaks first on one machine. Incremental runs avoid
it day to day; a `--full-refresh` still hits it. Fixes in order: dedup only within the late window (POS is at most 3 days
late), compact small files at landing, then move to a cluster. The likeliest real failure is a feed changing
shape: the run absorbs it and reports it, but nothing alerts anyone yet.
