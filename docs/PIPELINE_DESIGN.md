# Pipeline design: how bad data, drift and incremental loads are handled

The reasoning behind these choices is summarised in [`DECISIONS.md`](../DECISIONS.md). This page covers how
they work. Every outcome is logged in `ops.pipeline_issues` (issues) and `ops.run_log` (steps), and both
appear in the app's **Pipeline report** tab.

## Bad data: quarantine and report, don't fail

A run never stops because of its input.

- **Missing or unusable inputs:** a missing feed folder, an empty feed, or a missing or unreadable manifest
  is reported, and the run continues. If a feed has never loaded, an empty table is created from the
  contract so later steps can still run.
- **Unreadable files:** skipped, and their rows are counted as missing. A file is retried when it changes.
- **Bad rows** (no key, unreadable timestamp, impossible value): kept in silver with `_dq_status =
  'QUARANTINED'` and the reasons in `_dq_issues`, and left out of gold. A row with a fixable problem, such as
  an inferred unit, is marked `WARN` and still used. ERP change records that cannot be applied go to
  `silver.*_rejected`. ANSI mode is off, so a failed cast gives NULL rather than an error, and NULLs are
  never dropped.
- **Failed steps:** a step or stage that raises an error is logged. The tables it builds keep their
  previous version, and later steps run on what exists.
- **Checks:** 33 of the 49 checks run on silver before gold is built. ERROR checks still mean "the numbers
  are wrong", but they are reported rather than fatal; `kestrel run --strict` exits 1 for CI.
- **The cost:** a broken feed produces partial gold quietly unless someone reads the issue log. Alerting on
  ERROR issues is the missing piece.

## Type drift and renamed columns

- **Type drift:** files are grouped by schema. Each column gets one target type: the contract's type, else
  what bronze already holds, else a safe common type. A value is cast only when the cast does not change it
  (e.g. `"12"` → 12). Anything else (e.g. `"N/A"` into an int column) is kept as text in `_rescued_data`,
  the column is NULL for that row, and a `TYPE_CONFLICT` issue is logged. This follows the Auto Loader
  pattern.
- **Renamed columns:** a column with a name the contract doesn't use is mapped to a contract column only if
  all four tests pass:
  1. the names are related, after synonyms and fuzzy matching;
  2. the types are in the same family;
  3. the values look alike in range and distribution;
  4. the two columns are filled together on at most 1% of rows.

  Otherwise it's rejected. Both outcomes are reported in `ops.column_mapping`, with the evidence. When the
  contract column has no values to compare against, the decision rests on name and type alone, and the
  evidence says so. This is how the POS `qty` → `quantity_units` rename is found: from the data, not
  hard-coded.

## Temperature unit from values

Spellings are normalised first: `c`, `cs` and `celsius` become C; `f` becomes F; `k` and `kelvin` become K.
When a reading has no unit, it is resolved in this order:

1. **Kelvin:** a reading above 150, or a device-day median above 150. A reefer runs at -25 to +10 °C, so
   nothing in Celsius or Fahrenheit gets near 150.
2. **Fahrenheit:** a device-day median of 25 to 150.
3. **At or below 25:** ambiguous (it could be Celsius, or frozen goods in Fahrenheit), so the device's own
   reported unit decides, then the vendor's (COLDEYE is always F, THERMLOG always C).
4. **Otherwise:** Celsius is assumed, and the reading is flagged.

Every reading records how its unit was decided, in `unit_basis`. All temperatures are published in °C
(`temp_c`).

## Incremental loading

- **Transaction feeds** (POS, telemetry, WMS, ERP orders) are incremental:
  - **Bronze** appends only files it has not loaded. A ledger in `ops.file_inventory` tracks each file's
    path, size and modification time.
  - **Silver** MERGEs only the rows from new files, using a run-id watermark.
  - **Gold** replaces only the affected months (`replaceWhere`; sales and trips) or order keys (MERGE
    delete, then append; orders and order cycle).
- **Master and reference data** (outlet and product masters, reference CSVs) are overwritten in full, but
  only when a file is new, changed or removed. When a dimension changes, gold compares it against the Delta
  version it was last built from (time travel) and re-derives only the months the change reaches.
- **Every other full-rebuild step** records a signature of its inputs and is skipped when that signature is
  unchanged. The signature is the SQL text, the Delta version of each table it reads, the staging view's
  definition, and content fingerprints for small ops tables. A run with no new files takes about 85 s
  instead of about 180 s; most of what remains is Spark startup and the checks.
- **Full rebuilds by design:**
  - `fct_order` rebuilds when the PARTNER_API uplift estimate moves, because the estimate comes from all
    orders.
  - `telemetry_reading` rebuilds when a device's unit or clock decision flips, so every reading uses the
    same decision.
  - Any gold table rebuilds when its SQL changes.
- **Verified:** two incremental runs over injected bad data produced gold and silver identical, row for row,
  to one full refresh of the same files.
- **Known gap:** a transaction file rewritten in place is reloaded, but silver keeps keys the new version no
  longer contains. This is reported as `FILE_CHANGED`, and `--full-refresh` clears it.

## Spark also serves the app

Gold is Delta, not precomputed answers, so every page and every Ask question runs SQL when it's read. Spark
runs it, which costs a JVM start (about 15 s on first load). DuckDB or delta-rs would read gold in under a
second at this size, but would add a second SQL dialect, and the library and Ask would need porting and
testing against it. Keeping one engine means the SQL that builds gold is the SQL that queries it, and both
move to Databricks unchanged. If startup time matters, serve the overview from DuckDB first.
