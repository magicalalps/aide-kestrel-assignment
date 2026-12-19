"""Pipeline orchestration: bronze -> silver -> checks -> gold -> checks.

Continue, don't fail. A bad file, a bad row, a missing folder or even a failed
SQL step is recorded (ops.pipeline_issues, ops.run_log) and the run carries on
with the good data. Data-quality checks run twice: on silver before gold is
built, and on gold at the end; their results are reported, never fatal (use
`kestrel run --strict` to get a non-zero exit code when an ERROR check fails).

Incremental vs full (config.FEED_LOAD_MODE):
  silver  transaction tables MERGE only the bronze rows loaded since their last
          build (a watermark of run ids). Master data and reference tables are
          rebuilt in full.
  gold    fact tables built from transaction data replace only what changed:
          the months (fct_sales_line, agg_sales_daily, fct_reefer_trip) or the
          order keys (fct_order, fct_order_cycle) touched by new silver rows.
          They rebuild in full when an input they depend on changed (an outlet
          reclassified, a product's case pack corrected), because that can
          change any historical row. Dimensions and aggregates rebuild in full.
A table also rebuilds in full when it does not exist yet, or with --full-refresh.
"""
from __future__ import annotations

import hashlib
import re
import shutil
import time
from dataclasses import dataclass, field

from . import staging
from .config import LAKE_DIR, SQL_DIR
from .contracts import POS_UOM_ALIASES, TEMP_UNIT_ALIASES, sql_alias_case
from .issues import Run, load_state, save_state
from .spark import register_tables, table_exists, table_path


# ----------------------------------------------------------------------------- SQL helpers

def split_statements(sql: str) -> list[str]:
    # Strip line comments, then split on semicolons at end of line. Our SQL
    # never contains a literal ';' inside a string.
    body = "\n".join(l for l in sql.splitlines() if not l.strip().startswith("--"))
    return [s.strip() for s in re.split(r";\s*\n", body + "\n") if s.strip()]


def render(sql: str, run_id: str, scope: str = "TRUE") -> str:
    sql = (sql.replace("${lake}", str(LAKE_DIR)).replace("${run_id}", run_id)
              .replace("${scope}", scope))
    sql = re.sub(r"\$\{POS_UOM:([^}]+)\}", lambda m: sql_alias_case(m.group(1), POS_UOM_ALIASES), sql)
    sql = re.sub(r"\$\{TEMP_UNIT:([^}]+)\}", lambda m: sql_alias_case(m.group(1), TEMP_UNIT_ALIASES), sql)
    return sql


def drop_table(spark, layer: str, name: str) -> None:
    spark.sql(f"DROP TABLE IF EXISTS {layer}.{name}")
    shutil.rmtree(table_path(layer, name), ignore_errors=True)


def fingerprint(spark, table: str, cols: str = "*") -> str:
    r = spark.sql(f"SELECT count(*) AS n, sum(CAST(xxhash64({cols}) AS DECIMAL(38,0))) AS h FROM {table}").first()
    return f"{r['n']}:{r['h']}"


# ----------------------------------------------------------------------------- skip when unchanged

_REF = re.compile(r"\b((?:bronze|silver|gold|ops)\.[a-z_0-9]+|stg_[a-z_0-9]+)\b", re.I)
_OUT = re.compile(r"(?:CREATE OR REPLACE TABLE|CREATE TABLE IF NOT EXISTS|INSERT INTO|MERGE INTO)\s+"
                  r"((?:bronze|silver|gold|ops)\.[a-z_0-9]+)", re.I)


def _log_version(layer: str, name: str) -> int | None:
    logs = list((LAKE_DIR / layer / name / "_delta_log").glob("*.json"))
    return max(int(p.stem) for p in logs) if logs else None


def _input_sig(spark, ref: str) -> str | None:
    if ref.startswith("stg_"):          # a view over bronze: the table plus the mapping that shapes it
        feed = ref[4:]
        view = hashlib.sha256(staging.VIEW_SQL.get(feed, "").encode()).hexdigest()[:16]
        return f"{_log_version('bronze', feed)}|{view}"
    layer, name = ref.split(".")
    if not table_exists(layer, name):
        return None
    if layer == "ops":                  # small, rewritten every run: compare content, not version
        cols = [c for c in spark.read.format("delta").load(table_path(layer, name)).columns
                if not c.endswith("_at")]
        return fingerprint(spark, ref, ", ".join(f"`{c}`" for c in cols))
    return str(_log_version(layer, name))


def inputs_unchanged(spark, state: dict, key: str, sql_text: str, full_refresh: bool) -> tuple[bool, dict]:
    """(skip?, signature). The signature is the SQL plus every table or view it
    reads that it does not itself write. Record it with state["inputs"][key]
    only after the step succeeds."""
    outputs = {o.lower() for o in _OUT.findall(sql_text)}
    inputs = {r.lower() for r in _REF.findall(sql_text)} - outputs
    sig = {"__sql__": hashlib.sha256(render(sql_text, "RUN").encode()).hexdigest()[:16]}
    sig.update({i: _input_sig(spark, i) for i in sorted(inputs)})
    skip = (not full_refresh and state.get("inputs", {}).get(key) == sig
            and all(table_exists(*o.split(".")) for o in outputs))
    return skip, sig


# ----------------------------------------------------------------------------- silver

@dataclass
class SilverStep:
    file: str
    feed: str | None = None                 # incremental: bronze feed it consumes
    tables: list[str] = field(default_factory=list)  # silver tables it owns (dropped on full rebuild)
    context_for: str | None = None          # a decision change here forces a full rebuild of this table


SILVER_STEPS = [
    SilverStep("01_reference.sql"),
    SilverStep("02_erp_master.sql"),
    SilverStep("03_sales_order.sql", "erp_sales_order_header", ["sales_order", "sales_order_rejected"]),
    SilverStep("04_pos.sql", "pos_transactions", ["pos_sales_line"]),
    SilverStep("05_telemetry_context.sql", context_for="telemetry_reading"),
    SilverStep("06_telemetry.sql", "reefer_telemetry", ["telemetry_reading"]),
    SilverStep("07_wms.sql", "wms_scan_events", ["wms_scan"]),
    SilverStep("90_dq_summary.sql"),
]


def _telemetry_decisions(spark) -> dict[str, str]:
    d = {}
    for r in spark.sql("SELECT level, key, known_unit FROM silver.telemetry_unit_evidence").collect():
        d[f"unit:{r.level}:{r.key}"] = r.known_unit
    for r in spark.sql("SELECT firmware_version, clock_offset_hours FROM silver.telemetry_clock_offset").collect():
        d[f"clock:{r.firmware_version}"] = str(r.clock_offset_hours)
    return d


def run_silver(spark, run: Run, log=print) -> None:
    found = {p.name for p in (SQL_DIR / "silver").glob("*.sql")}
    listed = {s.file for s in SILVER_STEPS}
    if found - listed:
        run.issue("silver", "SQL_FILE_NOT_SCHEDULED", "WARN", obj=", ".join(sorted(found - listed)),
                  action="not run: add it to pipeline.SILVER_STEPS", log=log)
    state = load_state()
    rebuild: set[str] = set()
    for step in SILVER_STEPS:
        t0, mode, new_wm = time.time(), "full", None
        try:
            sig = None
            if not step.feed:
                # A full rebuild whose inputs are what they were last time gives the same tables.
                sql_text = (SQL_DIR / "silver" / step.file).read_text()
                skip, sig = inputs_unchanged(spark, state, f"silver/{step.file}", sql_text, run.full_refresh)
                if skip:
                    run.step("silver", step.file, "skipped", "NO_CHANGE", 0, time.time() - t0, "inputs unchanged")
                    log(f"  silver/{step.file:<40} {'skipped':>10}  [inputs unchanged]")
                    continue
            if step.feed:
                main = step.tables[0]
                wm_key = f"silver.{main}"
                full = run.full_refresh or not table_exists("silver", main) or main in rebuild
                if full:
                    for t in step.tables:
                        drop_table(spark, "silver", t)
                    wm = ""
                else:
                    wm = state["watermarks"].get(wm_key, "")
                    mode = "incremental"
                spark.sql(f"CREATE OR REPLACE TEMP VIEW batch_{step.feed} AS "
                          f"SELECT * FROM stg_{step.feed} WHERE _run_id > '{wm}'")
                new_wm = spark.sql(f"SELECT max(_run_id) FROM stg_{step.feed}").first()[0] or wm
                if not full and spark.sql(f"SELECT 1 FROM batch_{step.feed} LIMIT 1").count() == 0:
                    run.step("silver", f"silver.{main}", mode, "NO_CHANGE", 0, time.time() - t0)
                    log(f"  silver/{step.file:<40} {'no new rows':>10}  [{mode}]")
                    continue
            for stmt in split_statements((SQL_DIR / "silver" / step.file).read_text()):
                spark.sql(render(stmt, run.run_id))
            register_tables(spark)
            detail = ""
            if step.feed:
                main = step.tables[0]
                n = spark.sql(f"SELECT count(*) FROM silver.{main} WHERE _updated_run_id = '{run.run_id}'").first()[0]
                state["watermarks"][f"silver.{main}"] = new_wm
                save_state(state)
                detail = f"{n:,} rows inserted or updated"
            if step.context_for:
                now = _telemetry_decisions(spark)
                before = state["fingerprints"].get(f"context:{step.context_for}", {})
                changed = sorted(k for k in now if k in before and before[k] != now[k])
                if changed and table_exists("silver", step.context_for):
                    rebuild.add(step.context_for)
                    run.issue("silver", "INFERENCE_CONTEXT_CHANGED", "INFO", obj=f"silver.{step.context_for}",
                              action="rebuilt in full so every reading uses the same decision",
                              detail=", ".join(f"{k}: {before[k]} -> {now[k]}" for k in changed[:20]), log=log)
                state["fingerprints"][f"context:{step.context_for}"] = now
                save_state(state)
            if sig is not None:
                state.setdefault("inputs", {})[f"silver/{step.file}"] = sig
                save_state(state)
            run.step("silver", step.file, mode, "OK", None, time.time() - t0, detail)
            log(f"  silver/{step.file:<40} {time.time() - t0:6.1f}s  [{mode}]{'  ' + detail if detail else ''}")
        except Exception as e:  # noqa: BLE001 - a failed step is reported, the run continues
            run.issue("silver", "STEP_FAILED", "ERROR", obj=step.file,
                      action="step skipped; tables it builds keep their previous version",
                      detail=f"{type(e).__name__}: {str(e)[:800]}", log=log)
            run.step("silver", step.file, mode, "FAILED", None, time.time() - t0, str(e)[:800])
    _report_quarantine(spark, run, log)


def _report_quarantine(spark, run: Run, log=print) -> None:
    if not table_exists("ops", "quarantine_summary"):
        return
    rows = spark.sql("""SELECT table_name, sum(rows) AS rows FROM ops.quarantine_summary
                        WHERE row_status IN ('QUARANTINED', 'REJECTED') GROUP BY 1 ORDER BY 1""").collect()
    for r in rows:
        run.issue("silver", "ROWS_QUARANTINED", "WARN", obj=r.table_name, rows=r.rows,
                  action="kept in silver with the reasons in _dq_issues, left out of gold; "
                         "see ops.quarantine_summary", log=log)


# ----------------------------------------------------------------------------- gold

@dataclass
class Dep:
    """An input a gold table depends on. When its content changes, the table
    rebuilds in full, unless `months_sql` can say which months the change
    touches. months_sql sees {cur} (the table now) and {old} (the version the
    gold table was last built from) and returns one column of months."""
    table: str
    cols: str = "*"
    months_sql: str | None = None


# Outlet history: only channel, region, format and validity reach the sales
# fact. For each outlet whose timeline changed, the change starts at the
# earliest differing interval; sales of that outlet from then on are re-derived.
OUTLET_MONTHS = """
WITH n AS (SELECT outlet_code, version_no, valid_from_ist, valid_to_ist, channel, region_name, outlet_format FROM {cur}),
o AS (SELECT outlet_code, version_no, valid_from_ist, valid_to_ist, channel, region_name, outlet_format FROM {old}),
d AS ((SELECT * FROM n EXCEPT SELECT * FROM o) UNION ALL (SELECT * FROM o EXCEPT SELECT * FROM n)),
starts AS (
  SELECT d.outlet_code,
         min(CASE WHEN m.outlet_code IS NOT NULL THEN least(d.valid_to_ist, m.valid_to_ist) ELSE d.valid_from_ist END) AS since
  FROM d LEFT JOIN (SELECT * FROM n UNION ALL SELECT * FROM o) m
    ON m.outlet_code = d.outlet_code AND m.version_no = d.version_no AND m.valid_from_ist = d.valid_from_ist
   AND m.channel <=> d.channel AND m.region_name <=> d.region_name AND m.outlet_format <=> d.outlet_format
   AND m.valid_to_ist <> d.valid_to_ist
  GROUP BY d.outlet_code
)
SELECT DISTINCT s.business_month FROM silver.pos_sales_line s JOIN starts c
  ON s.outlet_code = c.outlet_code AND s.event_ts_ist >= c.since
WHERE s.business_month IS NOT NULL"""

# Product: a change to what the sales fact uses (category, brand, chilled flag,
# case pack, UOM table) re-derives every month that sold that SKU.
PRODUCT_MONTHS = """
WITH k AS (
  (SELECT sku_code, category, brand, is_chilled, case_pack, uom_table_eaches_per_case FROM {cur}
   EXCEPT SELECT sku_code, category, brand, is_chilled, case_pack, uom_table_eaches_per_case FROM {old})
  UNION ALL
  (SELECT sku_code, category, brand, is_chilled, case_pack, uom_table_eaches_per_case FROM {old}
   EXCEPT SELECT sku_code, category, brand, is_chilled, case_pack, uom_table_eaches_per_case FROM {cur}))
SELECT DISTINCT s.business_month FROM silver.pos_sales_line s LEFT SEMI JOIN k ON s.sku_code = k.sku_code
WHERE s.business_month IS NOT NULL"""


# Current outlet attributes: used for sales outside any interval (deleted outlets).
OUTLET_CURRENT_MONTHS = """
WITH k AS (
  (SELECT outlet_code, channel, region_name, outlet_format FROM {cur}
   EXCEPT SELECT outlet_code, channel, region_name, outlet_format FROM {old})
  UNION ALL
  (SELECT outlet_code, channel, region_name, outlet_format FROM {old}
   EXCEPT SELECT outlet_code, channel, region_name, outlet_format FROM {cur}))
SELECT DISTINCT s.business_month FROM silver.pos_sales_line s LEFT SEMI JOIN k ON s.outlet_code = k.outlet_code
WHERE s.business_month IS NOT NULL"""


@dataclass
class GoldIncremental:
    style: str                    # 'partitions' (replaceWhere) or 'keys' (delete + insert)
    column: str                   # partition column or key column in the target
    scope_expr: str               # the same column as the SQL statement's source sees it
    drivers: list[tuple[str, str | None]]  # (table, column) whose changed values drive the scope
    deps: list[Dep] = field(default_factory=list)


GOLD_INCREMENTAL = {
    "gold.fct_sales_line": GoldIncremental(
        "partitions", "business_month", "business_month",
        [("silver.pos_sales_line", "business_month")],
        [Dep("gold.dim_outlet_history", "outlet_code, version_no, valid_from_ist, valid_to_ist, "
             "channel, region_name, outlet_format", OUTLET_MONTHS),
         Dep("gold.dim_outlet", "outlet_code, channel, region_name, outlet_format", OUTLET_CURRENT_MONTHS),
         Dep("gold.dim_product", "sku_code, category, brand, is_chilled, case_pack, uom_table_eaches_per_case",
             PRODUCT_MONTHS),
         Dep("gold.dim_date")]),
    "gold.agg_sales_daily": GoldIncremental(
        "partitions", "business_month", "business_month", [("gold.fct_sales_line", None)]),
    "gold.fct_reefer_trip": GoldIncremental(
        "partitions", "service_month", "service_month",
        [("silver.telemetry_reading", "service_month")], [Dep("silver.dim_date")]),
    # The PARTNER_API uplift is estimated from all orders, so when the estimate
    # moves every order's comparable value moves: that is a full rebuild.
    "gold.fct_order": GoldIncremental(
        "keys", "order_number", "o.order_number", [("silver.sales_order", "order_number")],
        [Dep("gold.order_source_profile", "source_system, estimated_gross_uplift_factor"),
         Dep("silver.warehouse"), Dep("silver.dim_date")]),
    "gold.fct_order_cycle": GoldIncremental(
        "keys", "order_number", "order_number",
        [("silver.wms_scan", "order_number"), ("silver.sales_order", "order_number")],
        [Dep("silver.warehouse")]),
}


def _delta_version(spark, table: str) -> int | None:
    layer, name = table.split(".")
    if not table_exists(layer, name):
        return None
    return spark.sql(f"DESCRIBE HISTORY delta.`{table_path(layer, name)}` LIMIT 1").first()["version"]


CTAS = re.compile(r"^CREATE OR REPLACE TABLE (\S+) USING DELTA LOCATION '([^']+)'\s*"
                  r"(?:PARTITIONED BY \([^)]*\))?\s*AS\s+(.*)$", re.S | re.I)


def _sql_list(values) -> str:
    return ", ".join("'" + str(v).replace("'", "''") + "'" for v in sorted(values))


def run_gold(spark, run: Run, log=print) -> None:
    state = load_state()
    affected: dict[str, set | None] = {}   # table -> changed partition values; None = rebuilt in full
    for f in sorted((SQL_DIR / "gold").glob("*.sql")):
        t0 = time.time()
        text = f.read_text()
        sig = None
        if not {o.lower() for o in _OUT.findall(text)} & set(GOLD_INCREMENTAL):   # builds no incremental table
            skip, sig = inputs_unchanged(spark, state, f"gold/{f.name}", text, run.full_refresh)
            if skip:
                run.step("gold", f.name, "skipped", "NO_CHANGE", 0, 0, "inputs unchanged")
                log(f"  gold/{f.name:<40} {'skipped':>8}  [inputs unchanged]")
                continue
        failed = False
        for stmt in split_statements(text):
            m = CTAS.match(stmt)
            name = m.group(1) if m else None
            try:
                if name in GOLD_INCREMENTAL:
                    _gold_incremental(spark, run, state, affected, name, m, log)
                else:
                    spark.sql(render(stmt, run.run_id))
            except Exception as e:  # noqa: BLE001
                run.issue("gold", "STEP_FAILED", "ERROR", obj=name or f.name,
                          action="statement skipped; the table keeps its previous version",
                          detail=f"{type(e).__name__}: {str(e)[:800]}", log=log)
                run.step("gold", name or f.name, "-", "FAILED", None, 0, str(e)[:800])
                failed = True
        register_tables(spark)
        if sig is not None and not failed:
            state.setdefault("inputs", {})[f"gold/{f.name}"] = sig
        log(f"  gold/{f.name:<40} {time.time() - t0:6.1f}s")
    save_state(state)


def _gold_incremental(spark, run: Run, state: dict, affected: dict, name: str, m, log) -> None:
    cfg = GOLD_INCREMENTAL[name]
    layer, tname = name.split(".")
    path, body_tpl = render(m.group(2), run.run_id), m.group(3)
    t0 = time.time()
    wm_key, fp_key = name, f"deps:{name}"

    fps, versions = {}, {}
    for dep in cfg.deps:
        fps[dep.table] = fingerprint(spark, dep.table, dep.cols)
        versions[dep.table] = _delta_version(spark, dep.table)
    # The statement itself is an input: changed logic must reach every row.
    sql_fp = hashlib.sha256(m.group(0).encode()).hexdigest()[:16]
    fps["__sql__"], versions["__sql__"] = sql_fp, None
    before = state["fingerprints"].get(fp_key, {})
    changed = [d for d in cfg.deps if (before.get(d.table) or {}).get("fp") != fps[d.table]]
    sql_changed = (before.get("__sql__") or {}).get("fp") != sql_fp

    reason, extra, extra_why = None, set(), []
    if run.full_refresh:
        reason = "--full-refresh"
    elif not table_exists(layer, tname):
        reason = "table did not exist"
    elif fp_key not in state["fingerprints"]:
        reason = "no record of the inputs it was built from"
    elif sql_changed:
        reason = "its SQL changed"
    else:
        for tbl, _ in cfg.drivers:
            if tbl in affected and affected[tbl] is None:
                reason = f"{tbl} was rebuilt in full"
        for d in changed:
            old_v = (before.get(d.table) or {}).get("version")
            if reason or not d.months_sql or old_v is None:
                reason = reason or f"input changed: {d.table}"
                continue
            dl, dn = d.table.split(".")
            sql = d.months_sql.format(cur=d.table, old=f"delta.`{table_path(dl, dn)}` VERSION AS OF {old_v}")
            months = {r[0] for r in spark.sql(sql).collect()}
            extra |= months
            extra_why.append(f"{d.table} changed: {len(months)} month(s) affected")

    if reason:
        spark.sql(render(m.group(0), run.run_id, "TRUE"))
        affected[name] = None
        run.step("gold", name, "full", "OK", None, time.time() - t0, reason)
        log(f"    {name:<36} full rebuild ({reason})")
    else:
        wm = state["watermarks"].get(wm_key, "")
        values: set = set(extra)
        for tbl, col in cfg.drivers:
            if tbl in affected:
                values |= affected[tbl] or set()
            else:
                values |= {r[0] for r in spark.sql(
                    f"SELECT DISTINCT {col} FROM {tbl} WHERE _updated_run_id > '{wm}' AND {col} IS NOT NULL").collect()}
        if not values:
            affected[name] = set()
            run.step("gold", name, "incremental", "NO_CHANGE", 0, time.time() - t0)
            log(f"    {name:<36} incremental: nothing changed")
        elif cfg.style == "partitions":
            lst = _sql_list(values)
            df = spark.sql(render(body_tpl, run.run_id, f"{cfg.scope_expr} IN ({lst})"))
            (df.write.format("delta").mode("overwrite")
             .option("replaceWhere", f"{cfg.column} IN ({lst})").save(path))
            affected[name] = values
            run.step("gold", name, "incremental", "OK", None, time.time() - t0,
                     f"replaced {len(values)} {cfg.column} partition(s): {', '.join(sorted(values)[:12])}"
                     + (f" ({'; '.join(extra_why)})" if extra_why else ""))
            log(f"    {name:<36} incremental: replaced {len(values)} {cfg.column}(s)")
        else:
            view = f"affected_{tname}"
            spark.createDataFrame([(v,) for v in values], f"k string").createOrReplaceTempView(view)
            spark.sql(f"MERGE INTO {name} t USING {view} a ON t.{cfg.column} = a.k WHEN MATCHED THEN DELETE")
            df = spark.sql(render(body_tpl, run.run_id, f"{cfg.scope_expr} IN (SELECT k FROM {view})"))
            df.write.format("delta").mode("append").save(path)
            affected[name] = set()
            run.step("gold", name, "incremental", "OK", len(values), time.time() - t0,
                     f"re-derived {len(values):,} {cfg.column} key(s)")
            log(f"    {name:<36} incremental: re-derived {len(values):,} {cfg.column}(s)")
    state["watermarks"][wm_key] = run.run_id
    state["fingerprints"][fp_key] = {t: {"fp": fps[t], "version": versions[t]} for t in fps}
