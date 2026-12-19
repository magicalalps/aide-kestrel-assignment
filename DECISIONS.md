# Decisions

**Built.** A local Spark + Delta lakehouse (bronze → silver → gold → ops), run end to end by
`uv run kestrel run` (a full build from cold, then incremental). It has 49 data-quality checks (33 run on
silver before gold is built); 17 KPIs in one catalogue, validated against the code on every run; a
24-query parameterised library; a Streamlit app; and **Ask**.
Ask is Claude over gold/ops only, behind a read-only SQL guard, and it shows every query it ran. Every
gold fact row carries its raw file and row index. Why Spark: I can defend it, and the same SQL runs on
Databricks at 100x.

**Not built, deliberately.** Orchestration, dashboard polish, a semantic-layer product, and any tuning to make our numbers match the
Finance report. Cold chain by carrier is missing because no join path exists. WMS cycle time is not
fixed because the data cannot support it.

**Judgements**
- *"Reconcile to Finance" vs "it is not gospel".* Reconciling means explaining, not matching. The bridge
  steps are: published → replay of the legacy logic (file-arrival date, no dedup, till channel) →
  less duplicates (₹11.4 cr) → less mis-dating (nets to ~0, but moves lines between weeks) → less channel
  classification → governed. Divya is right on both counts. Yet even the replay misses the published
  figures by 35–59% a week on average, so ₹103 cr stays *unexplained*. I did not invent a transform to close it.
- *Channel* uses the ERP's point-in-time class, not the till's: the ERP owns classification, and KP-3155
  asks for point in time. But 85% of outlets were "reclassified", which moves ~₹90 cr out of GT. This is
  the most consequential open question and needs Sales Ops before board use. Till channel is kept on every row.
- *Cold chain "a third"* comes from COLDEYE Fahrenheit read as Celsius (38.3% of readings). Corrected, 7.2%
  of readings are above 8 °C. The contract's literal "any reading" makes 75% of trips breach, which
  measures door openings. Governed rule: a trip (device × IST day; there is no trip id) breaches on two
  consecutive readings above 8 °C within 120 min, giving **7.1%**. The rule is mine and needs Supply Chain
  sign-off; all four definitions are published side by side.
- *Dock-to-dispatch.* An order's scans span 3.6 warehouses and 4.7 days, and only 12.5% happen at the order's
  warehouse; 125 of 1.13M order-warehouse groups form a plausible cycle. Shipped as **not fit for decisions**,
  coverage shown, rather than as a confident median.
- *Service level.* The ERP never records delivery, so OTIF is impossible. Shipped as a dispatch proxy, provisional.
- *PARTNER_API order value.* Reported value untouched. A separately named comparable value removes the
  uplift, estimated each run (1.088×; tax shows none, which is consistent with freight).
- *Eaches before October 2025* are assumed, because the feed had no unit of measure; flagged per row.
- *The feed contract is wrong in five places; where it disagreed with the data, data won.*
  (1) `temp_unit` "populated by both vendors": blank on 8% of readings, for both. (2) ERP CDC "last record
  per key from the latest file is current state": 1.6% of records arrive in a later extract, 86 outlet keys
  tie on `__op_ts`, and all 2,880 order deletes carry the insert's timestamp. (3) Firmware clock offset
  "believed fixed": 2.1.4 still runs +7 h. (4) Excursion = "any reading above the band": 75% of trips would
  breach on one door-open reading. (5) POS is "modern trade and e-commerce": 51% of lines are General
  Trade, 18% HoReCa. Evidence, handling and the check guarding each, plus 14 undocumented behaviours, are in
  `docs/FEED_CONTRACT_ERRATA.md`.
- *Spark serves the app too.* Gold is Delta, not precomputed answers, so every page and every Ask question
  runs SQL at read time. Spark runs it, which costs a JVM start (~15 s on first load). DuckDB or delta-rs
  would read gold in under a second at this size, but would add a second SQL dialect. The library and Ask
  would need porting and testing against it. I kept one engine, so the SQL that builds gold is the SQL that
  queries it, and both move to Databricks unchanged. If startup matters, serve the overview from DuckDB first.

- *Bad data: quarantine and report, don't fail.* A run never stops on input. Missing feed folders or
  manifest, unreadable files, type drift, renamed columns and bad rows are each handled and written to
  `ops.pipeline_issues`; bad rows stay in silver as `QUARANTINED` (with reasons) and are left out of gold.
  ERROR checks still mean "the numbers are wrong", but they are reported, not fatal (`--strict` for CI).
  The cost: a broken feed now produces a partial gold quietly unless someone reads the issue log or the
  Data health page; alerting on `ERROR` issues is the missing piece.
- *Type drift.* A value is cast to the column's one type only when the cast does not change it; anything
  else is kept as text in `_rescued_data` (the Auto Loader pattern). *Renames* are accepted only when the
  name is related, the type family matches, the values look alike and the two columns are never populated
  together. The POS `qty` → `quantity_units` rename is now found this way, not hard-coded. A rename with
  no values to compare against is decided on name and type alone, and says so.
- *Temperature unit from values.* A reefer runs at -25..+10 °C, so a device-day median above 150 is Kelvin
  and 25-150 is Fahrenheit. At or below 25 it is ambiguous (Celsius, or frozen goods in Fahrenheit), so
  the device's own history decides, then the vendor's, then Celsius is assumed and flagged.
- *Incremental where data moves fast.* POS, telemetry, WMS and ERP orders: bronze appends new files,
  silver MERGEs, gold replaces affected months or order keys. Masters and reference data are overwritten,
  but only when one of their files changed: every full-rebuild step records a signature of its inputs
  (the SQL text, the Delta version of each table it reads, the staging view definition, content
  fingerprints for small ops tables) and is skipped when that signature is unchanged. A run with no
  new files takes ~85s instead of ~180s, most of it Spark startup and checks;
  when they change, gold diffs the dimension against the version it was last built from (Delta time
  travel) and re-derives only the months that change reaches. Two inputs force a full rebuild by design:
  the PARTNER_API uplift (estimated from all orders, so `fct_order` rebuilds when it moves) and the
  telemetry unit/clock inference (if a device's decision flips, every reading must use the same one).
  Verified: two incremental runs over injected bad data produce gold identical, row for row, to one full
  refresh of the same files. Known gap: a raw file rewritten in place is re-loaded, but silver keeps keys
  the new version no longer contains (reported as `FILE_CHANGED`; `--full-refresh` clears it).

**Next two weeks.** (1) Put the channel, excursion-rule and cycle-time questions to their owners; nothing
else moves the numbers as much. (2) Alert on `ERROR` rows in `ops.pipeline_issues`; dedup within a bounded late
window instead of against all of silver. (3) Databricks: Unity Catalog, a Workflows job, checks as expectations. (4) An
eval set for Ask: 50 questions with reference SQL, scored on every prompt change. (5) Schema contract tests
in bronze, with alerting.

**What breaks first, and at what volume.** Measured: at 10x (103M rows, 105k files) the unchanged code
passes every ERROR check in 33 min on a 16 GB laptop. The time goes to bronze (10 min, driven by file
count, not rows) and to the full-history dedup windows in silver (~5 min each for POS and telemetry;
telemetry already spills 14 GB). The nightly full rebuild outgrows a two-hour window at around 35x. At
100x the dedup windows shuffle ~400M rows per feed and spill well past 100 GB: that breaks first on one
machine. Fixes in order: process only new partitions and dedup within the late window (POS is at most
3 days late); compact small files at landing; then a cluster. The point-in-time outlet join (262 s at 10x)
is next. Ask and the app read gold aggregates and barely notice volume. The likeliest real failure is a
feed changing shape. Bronze now absorbs type and name drift and staging maps it to the contract, so the
run continues and reports it; nothing alerts anyone yet.
