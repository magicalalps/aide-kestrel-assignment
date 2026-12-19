# Kestrel Provisions: one set of numbers

An analytical foundation for Kestrel Provisions. It ingests the four raw feeds
(POS, reefer telemetry, WMS scans, ERP CDC) into a Delta lakehouse, applies
documented definitions, and serves the results in four places:

- a **KPI catalogue**: [`catalogue/kpis.yml`](catalogue/kpis.yml), rendered to [`docs/KPI_CATALOGUE.md`](docs/KPI_CATALOGUE.md)
- a **SQL query library**: [`sql/library/`](sql/library), parameterised and runnable from the CLI or the app
- a **Streamlit app**: overview, pipeline report (missing files, unreadable files, schema mismatches, renamed columns, quarantined rows, failures, run history), query library, KPI catalogue, Finance reconciliation, data-quality checks, and **Ask**
  (plain-English questions answered by Claude, which shows every query it ran)
- **data-quality checks**: `ops.dq_results`

Read [`DECISIONS.md`](DECISIONS.md) first. The assignment brief and the feed contract document
(`02_Feed_Contracts.md`) are supplied with the assignment pack and are not reproduced here. Source-documentation problems are listed in
[`docs/FEED_CONTRACT_ERRATA.md`](docs/FEED_CONTRACT_ERRATA.md).

## Cold start (one machine)

Prerequisites: **Java 17 or 21** (Spark runs on the JVM), **[uv](https://docs.astral.sh/uv/)**
(`brew install uv` or `curl -LsSf https://astral.sh/uv/install.sh | sh`), about 3 GB of free disk,
and 8 GB of RAM. uv installs Python 3.12 and every dependency into `.venv`; nothing is installed globally.
The first Spark start downloads the Delta Lake jars from Maven Central (one time, ~30 MB).

```bash
# 1. dependencies (pinned in uv.lock)
uv sync

# 2. data: not committed. Either point at the shipped dataset ...
export KESTREL_DATA_DIR=/path/to/AIDE_Assignment_Pack/data
#    ... or regenerate it with the assignment's generator (supplied separately, not in this repo;
#    copy generate_dataset.py into the repo root first; fixed seed, ~1 minute):
uv run python generate_dataset.py --scale 1 --out data

# 3. build everything: bronze -> silver -> checks -> gold -> checks -> docs
#    (first run is a full build; later runs load only new transaction files)
uv run kestrel run

# 4. use it
uv run streamlit run app/streamlit_app.py      # http://localhost:8501
uv run kestrel q list                           # the query library
uv run kestrel q run sales/gross_sales_by_channel_quarter
uv run kestrel q run cold_chain/chilled_trip_breach_rate_by_month -p from_month=2026-01
```

**Ask** needs Claude API credentials. Either export `ANTHROPIC_API_KEY`, or copy
`.env.example` to `.env` (git-ignored) and fill it in. Then:

```bash
uv run kestrel ask "What proportion of chilled trips breached temperature by month?"
```

Everything else works without credentials.

## Commands

| Command | What it does |
|---|---|
| `uv run kestrel run [--from bronze\|silver\|gold\|check\|docs]` | Run the pipeline (incremental after the first run), or resume from a stage |
| `uv run kestrel run --full-refresh` | Ignore what was loaded before; re-read every file and rebuild every table |
| `uv run kestrel run --strict` | As `run`, but exit 1 if an ERROR check or a step failed (the run still completes) |
| `uv run kestrel check [--strict]` | Data-quality checks; `--strict` exits 1 if any ERROR check fails |
| `uv run kestrel q list \| show <id> \| run <id> -p name=value` | Query library |
| `uv run kestrel sql "SELECT ..."` | Ad-hoc Spark SQL against `bronze.* silver.* gold.* ops.*` |
| `uv run kestrel ask "..."` | Plain-English question; prints each SQL statement run, then the answer |
| `uv run kestrel docs` | Validate `catalogue/kpis.yml` against the library and pipeline, and render it |
| `uv run kestrel test-library` | Run every library query with default parameters |
| `uv run pytest` | Fast tests: SQL guard, parameter validation, catalogue consistency, schema-drift rules |

Configuration is by environment variable (see `.env.example`): `KESTREL_DATA_DIR`,
`KESTREL_LAKE_DIR`, `KESTREL_DRIVER_MEMORY` (default 6g), `KESTREL_SHUFFLE_PARTITIONS`,
`KESTREL_SPARK_MASTER`, `KESTREL_ASK_MODEL` (default `claude-opus-5-5`).

## Layout

```
kestrel/            Python: Spark session, bronze ingestion, staging (contract + schema drift),
                    pipeline (incremental orchestration), checks, issue log, library, catalogue, ask
sql/silver/         cleaning and conforming, one file per source (Spark SQL, read top to bottom)
sql/gold/           dimensions, facts, reconciliation, ops tables
sql/library/        the query library, by domain; header comments declare title, KPIs, parameters
catalogue/kpis.yml  the KPI catalogue (source of truth)
app/                Streamlit app
docs/               generated catalogue, feed-contract errata, pipeline design
tests/              pytest
```

The assignment brief, feed contracts and `generate_dataset.py` are supplied with the assignment
pack and are not published here.

## How it works

```
raw Parquet ──► bronze (Delta)        as landed, plus _source_file, _source_row, _run_id, _rescued_data;
                                      transaction feeds append only new files, master data is overwritten
            ──► staging (views)       each feed in its contract shape: renamed columns mapped only when
                                      their values show the same information, missing columns as NULL
            ──► silver (Delta)        dedup, UTC→IST, units, clock offset, CDC replay (SCD2 for outlets);
                                      transaction tables MERGE new rows; every row kept and labelled
                                      OK / WARN / QUARANTINED with its reasons in _dq_issues
            ──► checks (silver)       before gold is built
            ──► gold (Delta)          conformed dims and facts (quarantined rows left out), Finance
                                      reconciliation, cold-chain trips, order cycle, ops gap detection;
                                      facts replace only the months or orders that changed
            ──► checks (gold)         ops.dq_results (ERROR = our logic is broken,
                                      WARN = known source defect, sized)
            ──► catalogue / library / app / ask
```

**Bad data does not stop the run.** Everything the pipeline could not use as-is is handled and
reported, and the run carries on with the good data:

| Problem | What happens | Reported in |
|---|---|---|
| Feed folder missing, or no files | Feed skipped this run; last loaded data kept (an empty table is created from the contract if there was none) | `ops.pipeline_issues` |
| Manifest missing or unreadable | Run continues; partitions marked `NO_MANIFEST` | `ops.pipeline_issues`, `ops.manifest_reconciliation` |
| Unreadable file | Not loaded (quarantined); retried if the file changes | `ops.pipeline_issues`, `ops.file_inventory` |
| Same column, different type in different files | Cast to one type where the value is unchanged (`"12"` → 12); values that would change (`"N/A"`, `"2.5"` → int) are kept as text in `_rescued_data`, NULL in the column | `ops.pipeline_issues` (`TYPE_CONFLICT`, `TYPE_CAST_LOSSLESS`) |
| Column under a different name | Used for the contract column only if name, type and values show the same information and the two are never both populated; otherwise kept in bronze but not used | `ops.column_mapping`, `ops.pipeline_issues` |
| Bad row (no key, unreadable time, implausible temperature, ...) | Kept in silver as `QUARANTINED` with reasons, left out of gold | `ops.quarantine_summary` |
| Missing temperature unit, or `cs`/`celsius`/`kelvin` spellings | Spellings normalised; missing units read from the values (Kelvin > 150, Fahrenheit 25-150 by device-day median), else device then vendor history; all published in °C | `silver.telemetry_reading.unit_basis` |
| A SQL step fails | Step skipped, its tables keep their previous version, later steps run | `ops.pipeline_issues`, `ops.run_log` |

**Incremental loads.** Transaction feeds (POS, telemetry, WMS, ERP sales orders) are incremental:
bronze reads only files it has not loaded (tracked by path, size and modification time in
`ops.file_inventory`), silver MERGEs only those rows, and gold replaces only the months
(sales, trips) or order keys (orders, order cycle) they touch. Slow-moving data (ERP outlet and
product masters, reference CSVs) is overwritten in full whenever any of its files is new, changed or
removed, and left as it is otherwise; when it changes, gold works out which months the change
reaches (e.g. sales of a reclassified outlet from the date of the change) and re-derives those.
Every other full-rebuild step (silver reference/master/context/summary, gold dimensions,
reconciliation, data gaps) is skipped when its SQL and every table it reads are unchanged since
its last build. `ops.run_log` says, table by table, what each run did and why.
Watermarks and input fingerprints live in `lakehouse/_state/pipeline_state.json`.

Tables are Delta under `lakehouse/<layer>/<table>` and are addressed as `<layer>.<table>`
in SQL. Local Spark has no persistent metastore, so `kestrel.spark.register_tables` re-registers
them on session start; on Databricks, Unity Catalog would own those names.

**Lineage.** Every governed fact row carries `_source_file` and `_source_row`, the
Parquet file and the row index within it. `sql/library/sales/trace_figure_to_source_rows.sql`
drills from a figure down to those rows. Delta time travel gives the history of every table.

## The illustrative questions

| # | Question | Where |
|---|---|---|
| 1 | Gross sales by channel, last complete fiscal quarter | `sales/gross_sales_by_channel_quarter` |
| 2 | Compared with the Finance weekly report, and why | `sales/finance_report_reconciliation_summary`, `..._weekly`, `sales/channel_till_vs_erp` |
| 3 | Units sold last month, in eaches | `sales/units_sold_eaches_by_month` |
| 4 | Chilled trips breaching, by month and carrier | `cold_chain/chilled_trip_breach_rate_by_month` (no carrier link exists; see catalogue) |
| 5 | Median dock-to-dispatch by warehouse | `warehouse/dock_to_dispatch_by_warehouse` (not fit for decisions; see catalogue) |
| 6 | Outlets that changed channel, and when | `master_data/outlet_channel_changes` |
| 7 | Order value by source system, comparability | `orders/order_value_by_source` |
| 8 | Days missing data, and how we would know | `data_quality/missing_data_days` |
| - | What the last run quarantined, rescued, mapped or skipped | `data_quality/pipeline_issues`, `data_quality/quarantine_summary`, `data_quality/column_mapping`, `data_quality/run_steps` |

## Tests

`uv run pytest` runs in seconds without Spark or data. It covers the SQL guard,
library parameter validation, injection attempts, catalogue-to-code consistency, and the
schema-drift rules (lossless casts, rename judgement, unit spellings).
`uv run kestrel test-library` and `uv run kestrel check --strict` are the
integration tests against a built lakehouse.
