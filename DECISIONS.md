# Decisions

This document explains what I built, what I chose not to build, and the judgement calls I made where the
brief was unclear or turned out to be wrong. It is written so that someone new to data engineering can
follow it. Technical words are explained in the [glossary](#glossary) at the end.

- How each piece works in detail: [`docs/PIPELINE_DESIGN.md`](docs/PIPELINE_DESIGN.md)
- Evidence for every place the feed contract is wrong: [`docs/FEED_CONTRACT_ERRATA.md`](docs/FEED_CONTRACT_ERRATA.md)

---

## The short version

- I built a small **data pipeline** that runs on a laptop. It takes Kestrel's raw files (till sales, ERP
  orders, fridge temperature sensors, warehouse scans), cleans them, and turns them into trustworthy
  business numbers (KPIs). One command runs everything: `uv run kestrel run`.
- The numbers do **not** match Finance's board report, and I did **not** force them to. Instead I show,
  step by step, where the difference comes from.
- The feed contract (the document that says what the data should look like) is wrong in five places.
  Where the contract and the data disagree, I followed the data and wrote down the evidence.
- Bad data never crashes the pipeline. Bad rows are set aside, labelled with a reason, and reported.
- Three questions only the business can answer: which **sales channel** a shop belongs to, what counts as
  a **temperature breach**, and how to measure **warehouse cycle time**. Each needs a business owner to
  confirm my answer.

---

## 1. What I built

### The pipeline in one picture

Data flows through four layers. Each layer has one job, like stations on an assembly line:

```
 raw files ──► BRONZE ──► SILVER ──► GOLD ──► app, SQL library, "Ask"
                 │           │          │
                 └───────────┴──────────┴──► OPS (run log, quality checks, issues)
```

| Layer | Plain-English job | Example |
|---|---|---|
| **Bronze** | Keep an exact copy of every file as it arrived. Tag each row with the file name and row number it came from. | A till sales row from a daily POS file, untouched. |
| **Silver** | Clean it up: fix data types, remove duplicates, put changes in the right order. Bad rows are **flagged, not deleted**. | The same row, with its date as a real date, its duplicate removed, and its channel looked up. |
| **Gold** | Build the business tables and the 17 KPIs, using only rows that passed the checks. | "Gross sales by channel by month." |
| **Ops** | Record what happened on every run: which steps ran, the 49 data-quality checks, and open issues. | "Check `pos_duplicate_rate` = 2.1%, PASS." |

Because every gold row keeps its source file and row number, any number on a screen can be traced back to
the exact line in the exact file it came from.

### What sits on top

- **A KPI catalogue.** One file (`catalogue/kpis.yml`) that defines all 17 KPIs in words. On every run the
  pipeline checks that the code still matches these definitions.
- **A SQL library.** 24 ready-made, tested queries for common questions.
- **A Streamlit app.** A simple web page showing the KPIs, the data-quality results and the run report.
- **Ask.** Type a question in English. Claude writes SQL to answer it, but it can only read the gold and
  ops tables, and a guard blocks anything that is not a read-only query. Every answer shows the SQL it ran,
  so you can check it.

### Why Spark, on one laptop?

Spark is more than a laptop needs, but the same SQL runs **unchanged** on Databricks at 100 times the data
volume. The price is that the app takes about 15 seconds to start the first time. I accepted that so there
is one engine and one SQL dialect everywhere, not one for the pipeline and another for the app.

---

## 2. What I deliberately did not build

| Not built | Why not |
|---|---|
| Orchestration (a scheduler), alerting, a polished dashboard, a semantic layer | Production plumbing. Useful later, but not the hard part of this problem. |
| Any "tuning" to make our numbers match Finance's report | That would hide the real problem. See judgement 1. |
| Cold chain broken down by carrier | No field in the data links a temperature sensor to a carrier, so there is nothing to join on. |
| A repaired warehouse cycle-time KPI | Only 125 of 1.13 million warehouse cycles have believable start and end scans. The data cannot support the number. |

---

## 3. Judgement calls

Each judgement follows the same pattern: **the problem**, **what I decided**, **why**, and **what is still
open**.

### Judgement 1: Reconcile with Finance by *explaining* the gap, not closing it

**The problem.** Finance's board report shows one revenue figure. When I rebuilt revenue from the raw
feeds, I got a different one. The obvious temptation is to tweak the logic until the two numbers match.

**What I decided.** I built a **bridge**: a step-by-step walk from the board's number to mine, where each
step explains one piece of the difference.

The report comes from a nightly script written by an analyst who has left. There is no code and no
written definition, only its output. So the bridge starts from **my best reconstruction of that script**,
based on three clues in the brief:

- **No duplicate removal.** The feed contract says the partner delivers "at least once" and "the nightly
  script was never changed".
- **Weeks by the date the file arrived, not the date of the sale.** Supply Chain says the report "books
  sales on the wrong day".
- **The till's channel**, with no lookup in the ERP.

```
Board report figure (weeks it covers)          ₹458.9 cr
  → Reconstructed old script, run on the feeds ₹556.2 cr
  → minus duplicate rows                       −₹11.4 cr
  → minus sales filed under the wrong date      (tiny)
  → re-assign sales to the right channel        (moves money between channels; total unchanged)
  = Governed figure (my answer)                ₹544.8 cr
```

**Why.** A number tuned to match tells you nothing. A bridge tells Finance exactly what changed and why.

**What is still open.** If the reconstruction were complete, it would reproduce the board figure. It
misses by 35–59% a week, in both directions by channel. So the old script did something the clues do not
reveal, or used inputs that are not in these feeds. About **₹103 cr stays labelled "unexplained"**. I did
not invent a step to make it go away. The next step is to find someone who ran the script, or its source
code.

### Judgement 2: A shop's sales channel comes from the ERP, as it was on the day of the sale

**The problem.** Every sale needs a channel: General Trade (small shops), Modern Trade (supermarkets),
HORECA (hotels, restaurants, cafés) or E-commerce. Two systems give an answer, and they disagree: the till
(POS) and the ERP's outlet list.

**What I decided.** Use the **ERP's** classification, **as it was on the day of the sale**. The pipeline
keeps a history of each outlet's channel, so a sale in March uses the March channel even if the outlet was
reclassified in June.

**Why.** The ERP is the system that owns customer classification. The till's channel is whatever was set
up at the counter.

**What is still open.** 85% of outlets were reclassified during the period. That moves about **₹90 cr out
of General Trade** into other channels. This is the single biggest open question. Sales Ops must confirm it
before these numbers go to the board. The till's channel is kept on every row, so it can still be compared.

### Judgement 3: The cold-chain breach rate is about 7%, not "a third"

**The problem.** Fridge sensors send temperature readings. The safe limit is 8 °C. A naive count says
over a third of readings are too hot.

**What I found.** Most of those "hot" readings are **in Fahrenheit but were being read as Celsius**. 46 °F
is a perfectly cold 7.8 °C, but read as Celsius it looks like 46 °C. 8% of readings have no unit at all, so
I infer it from the values: above 150 must be Kelvin, and a typical range of 25–150 means Fahrenheit.
After converting, only about 7% of readings are above 8 °C.

**What I decided.** A **trip** is one sensor for one day (India time). A trip **breaches** when **two
readings in a row** are above 8 °C and no more than 120 minutes apart. By that rule, **7.1% of trips**
breach.

**Why two readings?** A single warm reading usually means someone opened the door. Under the rule "any
reading above 8 °C counts", **75%** of trips would fail. That measures door openings, not spoiled stock.

**What is still open.** The rule is my choice, and Supply Chain must sign off on it. So I publish all four
candidate definitions side by side, and they can pick one.

### Judgement 4: Weak KPIs are labelled, not hidden

Some numbers the brief asks for cannot be measured properly from this data. I still show them, with an
honest label:

| KPI | Problem | What I did |
|---|---|---|
| Dock-to-dispatch time | Only 125 of 1.13 M warehouse cycles are believable | Marked **not fit for decisions** |
| Service level (on time) | The ERP never records *delivery*, only *dispatch*, and only a third of orders have a dispatch date | Shown as a **dispatch proxy**, clearly labelled |
| PARTNER_API sales | This source reports values about 8.8% higher than comparable sources | Shown **both** as reported and adjusted (÷1.088) so it compares fairly |
| Units sold before Oct 2025 | The till did not say whether a quantity meant single items or cases | **Assumed single items** and flagged those rows |

### Judgement 5: The feed contract is wrong in five places, and the data wins

The feed contract says what each data source should look like. In five places the actual data proves it
wrong:

| The contract says | The data shows | What I did |
|---|---|---|
| Every temperature has a unit | `temp_unit` is blank on 8% of readings | Infer the unit from the values (judgement 3) |
| For ERP changes, take the last record per key from the latest file | Some changes arrive in later files, and some share a timestamp | Replay changes in the order they happened in the ERP (`__op_ts`, then `__seq`). A delete is final. |
| Sensor clocks are correct | Firmware 2.1.4 runs 7 hours fast | Detect the offset per firmware version and correct it |
| A trip fails if any reading is above the limit | That fails 75% of trips | Use the two-readings rule (judgement 3) |
| POS sales are mostly Modern Trade and E-commerce | 51% are General Trade | Follow the data |

The errata file also lists **14 undocumented behaviours** I found along the way.

### Judgement 6: Bad data is quarantined and reported, never fatal

**The problem.** Real feeds break: a column gets renamed, a number arrives as text, a file is corrupt. If
the pipeline crashes on every problem, nobody gets any numbers.

**What I decided.** Bad rows are **quarantined**. They stay in silver with a status (`OK`, `WARN` or
`QUARANTINED`) and a written reason, but they are kept out of gold. Every problem appears in the ops
tables and the app.

When a feed changes shape, the pipeline decides from the evidence, not by guessing:

- **A column changes type** (say, a number now arrives as text). It is converted only if *no value
  changes* in the conversion. Otherwise the original text is kept to one side so nothing is lost.
- **A column is renamed.** The new name is accepted only if the name, the type and the values all agree
  with the old column. This is how `qty` was safely mapped to `quantity_units`.
- **A temperature unit is missing.** It is inferred from the values (judgement 3).

**What it costs.** With no alerting yet, a broken feed could quietly produce incomplete gold tables. Someone
has to look at the ops report. Alerting is high on the to-do list.

### Judgement 7: Only reprocess what changed

**The problem.** Rebuilding everything from scratch every day gets slow as data grows.

**What I decided.**

- **Fast-moving feeds** (sales, sensors, warehouse scans) load **only new files**. The gold tables then
  recompute only the months or orders those files touched.
- **Reference data** (product list, outlet list) is small, so it is fully reloaded whenever its files
  change.
- I checked that an incremental run gives **exactly the same rows** as a full rebuild.

---

## 4. What I would do with two more weeks

1. **Get answers from the business owners** on the channel rule, the breach rule and warehouse cycle time.
   Nothing else changes the numbers as much.
2. **Add alerting**, so an ERROR-level issue notifies someone instead of sitting in a report.
3. **Move to Databricks:** Unity Catalog for permissions, a scheduled Workflows job, and the quality checks
   as built-in expectations.
4. **Test Ask properly:** 50 questions with known-correct SQL, re-scored every time the prompt changes.

---

## 5. What breaks first in production, and at what volume

**What I measured.** At 10 times today's data (103 million rows, 105,000 files), before incremental loading
existed, a full build took **33 minutes on a 16 GB laptop** and passed every ERROR check. The weak spot was
duplicate removal in silver. It compares rows across the full history, needs more memory than the laptop
has, and **spills 14 GB to disk**.

**What breaks first.** At 100 times the data, that spill would pass **100 GB**. That is what breaks first
on a single machine. Daily incremental runs avoid it, but a full rebuild (`--full-refresh`) still hits it.

**How I would fix it, in order:**

1. Only check for duplicates within the window where late data can arrive (POS sales arrive at most 3
   days late), not across all history.
2. Merge many small files into fewer large ones as they land.
3. Move to a cluster (Databricks).

**The likeliest real-world failure** is not volume. It is **a feed changing shape**. The pipeline absorbs
and reports the change, but until alerting is built, nobody is told.

---

## Glossary

| Term | Meaning |
|---|---|
| **Pipeline** | Code that moves data from raw files to finished tables, step by step. |
| **Lakehouse** | Files on disk that behave like database tables (here, Delta tables). |
| **Spark** | An engine that processes large data in parallel. The same code runs on a laptop or a cluster. |
| **Delta** | A table format on top of files. It adds safe updates, change history and "time travel" to old versions. |
| **Bronze / Silver / Gold** | Raw copy / cleaned data / business-ready tables. |
| **KPI** | Key performance indicator: a business number such as gross sales or breach rate. |
| **POS** | Point of sale: the shop till. |
| **ERP** | The company's central business system (orders, outlets, products). |
| **WMS** | Warehouse management system: scans as goods move through a warehouse. |
| **CDC (change data capture)** | A feed that sends only *changes* (insert, update, delete), not whole tables. They must be replayed in the order they happened. |
| **SCD2** | Keeping every past version of a record with "valid from" and "valid to" dates, so you can ask "what was true on that day?" |
| **Quarantine** | Keep a bad row, flag it with a reason, and leave it out of the final numbers. |
| **Incremental load** | Process only new or changed data, not everything. |
| **Spill** | When a computation needs more memory than is available, so it writes to disk and slows down sharply. |
| **₹ cr** | Crore rupees. 1 crore = 10 million rupees. |
