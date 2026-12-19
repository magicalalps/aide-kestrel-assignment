"""Bronze: land raw Parquet into Delta with lineage, without failing on bad input.

Rules for this layer:
  * No business logic. No dedup, no renames, no business typing. Bronze is the
    raw feed, queryable, with enough lineage to point at the exact source row.
  * Every file is inventoried and its footer checked before Spark touches it.
    An unreadable file is quarantined (not loaded) and reported. A missing feed
    folder, a feed with no files, or a missing manifest is reported, and the
    run carries on with what is there.
  * Transaction feeds are incremental: only files not loaded before (or whose
    size or modification time changed) are read and appended. Master data is
    re-read in full and overwritten. See config.FEED_LOAD_MODE.
  * Type drift between files does not fail the load. Files are read in groups
    of identical schema; each column is cast to one type per column where the
    cast keeps the same information, and any value that would change is kept
    as text in `_rescued_data` (see kestrel.schema). Renamed columns land
    under their own name; whether silver may use them is decided in staging.

Lineage: every bronze row carries _source_file and _source_row (the row's
index within that file), _run_id (the run that loaded it) and _rescued_data.
"""
from __future__ import annotations

import datetime as dt
from collections import Counter, defaultdict
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
from pyspark.sql import SparkSession, functions as F, types as T

from .config import FEED_LOAD_MODE, MANIFEST, RAW_DIR, REF_DIR
from .contracts import FEEDS as CONTRACT, REFERENCE
from .issues import Run, load_state, save_state
from .schema import choose_target_type, lossless_cast_sql
from .spark import table_exists, table_path

# feed name -> (relative dir, partition column)
FEEDS = {
    "pos_transactions": ("pos_transactions", "ingest_date"),
    "reefer_telemetry": ("reefer_telemetry", "dt"),
    "wms_scan_events": ("wms_scan_events", "dt"),
    "erp_outlet_master": ("erp_cdc/outlet_master", "extract_date"),
    "erp_product_master": ("erp_cdc/product_master", "extract_date"),
    "erp_sales_order_header": ("erp_cdc/sales_order_header", "extract_date"),
}
LINEAGE = ["_source_file", "_source_row", "_ingested_at", "_run_id", "_rescued_data"]

INVENTORY_SCHEMA = T.StructType([
    T.StructField("feed", T.StringType()), T.StructField("partition", T.StringType()),
    T.StructField("partition_date", T.StringType()), T.StructField("file_path", T.StringType()),
    T.StructField("bytes", T.LongType()), T.StructField("mtime_ns", T.LongType()),
    T.StructField("readable", T.BooleanType()), T.StructField("row_count", T.LongType()),
    T.StructField("n_columns", T.LongType()), T.StructField("schema_sig", T.StringType()),
    T.StructField("error", T.StringType()), T.StructField("first_seen_run", T.StringType()),
    T.StructField("loaded_run", T.StringType()), T.StructField("inventoried_at", T.TimestampType()),
])


def pandas_rows(df: pd.DataFrame, schema: T.StructType) -> list[tuple]:
    """Plain Python tuples matching `schema` for spark.createDataFrame: NaN -> None,
    numpy and float-with-NaN integers -> int, pandas Timestamps -> datetime
    (TimestampNTZType rejects pd.Timestamp, LongType rejects 1.0)."""
    def py(v, t):
        if v is None or (not isinstance(v, (str, bytes, bool)) and pd.isna(v)):
            return None
        if isinstance(v, pd.Timestamp):
            return v.to_pydatetime()
        if hasattr(v, "item"):
            v = v.item()
        if isinstance(t, (T.LongType, T.IntegerType)):
            return int(v)
        if isinstance(t, T.BooleanType):
            return bool(v)
        return v
    types = [f.dataType for f in schema.fields]
    cols = [f.name for f in schema.fields]
    return [tuple(py(v, t) for v, t in zip(r, types)) for r in df[cols].itertuples(index=False)]


# ----------------------------------------------------------------------------- inventory

def inventory_files(spark: SparkSession, run: Run, full_refresh: bool, log=print) -> pd.DataFrame:
    """Walk the landing zone. Footers are read only for files not seen before
    (or changed); known files keep their recorded status. Adds a `change`
    column: new | changed | unchanged."""
    known = pd.DataFrame(columns=[f.name for f in INVENTORY_SCHEMA])
    if not full_refresh and table_exists("ops", "file_inventory"):
        known = spark.read.format("delta").load(table_path("ops", "file_inventory")).toPandas()
    known_by_path = {r.file_path: r for r in known.itertuples(index=False)}
    now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)

    rows = []
    for feed, (rel, part_col) in FEEDS.items():
        root = RAW_DIR / rel
        if not root.is_dir():
            run.issue("bronze", "FEED_FOLDER_MISSING", "WARN", feed=feed, obj=str(root),
                      action="feed skipped this run; existing bronze data kept", log=log)
            continue
        files = sorted(root.glob(f"{part_col}=*/*.parquet"))
        if not files:
            run.issue("bronze", "FEED_NO_FILES", "WARN", feed=feed, obj=str(root),
                      action="feed skipped this run; existing bronze data kept", log=log)
            continue
        for f in files:
            st = f.stat()
            old = known_by_path.get(str(f))
            if old is not None and old.bytes == st.st_size and old.mtime_ns == st.st_mtime_ns:
                rec = old._asdict()
                rec["change"] = "unchanged"
                rows.append(rec)
                continue
            rec = {"feed": feed, "partition": f.parent.name,
                   "partition_date": f.parent.name.split("=", 1)[1], "file_path": str(f),
                   "bytes": st.st_size, "mtime_ns": st.st_mtime_ns, "readable": True,
                   "row_count": None, "n_columns": None, "schema_sig": None, "error": None,
                   "first_seen_run": run.run_id if old is None else old.first_seen_run,
                   "loaded_run": None, "inventoried_at": now,
                   "change": "new" if old is None else "changed"}
            try:
                pf = pq.ParquetFile(f)
                rec["row_count"] = pf.metadata.num_rows
                rec["n_columns"] = pf.metadata.num_columns
                rec["schema_sig"] = "|".join(f"{n}:{t}" for n, t in zip(pf.schema_arrow.names, pf.schema_arrow.types))
            except Exception as e:  # noqa: BLE001 - any failure means quarantine
                rec["readable"] = False
                rec["error"] = f"{type(e).__name__}: {str(e)[:200]}"
            rows.append(rec)

    inv = pd.DataFrame(rows, columns=[f.name for f in INVENTORY_SCHEMA] + ["change"])
    gone = set(known_by_path) - set(inv["file_path"])
    inv.attrs["feeds_with_removed_files"] = {known_by_path[p].feed for p in gone}
    if gone:
        feeds = Counter(known_by_path[p].feed for p in gone)
        for feed, n in feeds.items():
            run.issue("bronze", "FILES_REMOVED_FROM_LANDING", "WARN", feed=feed, rows=None,
                      action="rows already loaded are kept in bronze",
                      detail=f"{n} previously loaded file(s) no longer in the landing zone", log=log)
    for r in inv[(~inv["readable"].astype(bool)) & (inv["change"] != "unchanged")].itertuples():
        run.issue("bronze", "FILE_UNREADABLE", "WARN", feed=r.feed, obj=r.file_path,
                  action="file quarantined, not loaded", detail=r.error, log=log)
    still_bad = inv[(~inv["readable"].astype(bool)) & (inv["change"] == "unchanged")]
    for feed, n in still_bad.groupby("feed").size().items():
        run.issue("bronze", "FILE_STILL_QUARANTINED", "INFO", feed=feed,
                  action="still unreadable, still not loaded", detail=f"{n} file(s)", log=log)
    for r in inv[(inv["change"] == "changed") & inv["readable"].astype(bool)].itertuples():
        full = FEED_LOAD_MODE.get(r.feed, "full") == "full"
        run.issue("bronze", "FILE_CHANGED", "INFO" if full else "WARN", feed=r.feed, obj=r.file_path,
                  action="feed re-read in full and overwritten" if full else
                         "re-loaded: its old rows are replaced in bronze; silver keeps any keys "
                         "the new version no longer contains", log=log)
    return inv


def save_inventory(spark: SparkSession, inv: pd.DataFrame) -> None:
    out = inv.copy()
    out["readable"] = out["readable"].astype(bool)
    recs = pandas_rows(out, INVENTORY_SCHEMA)
    (spark.createDataFrame(recs, INVENTORY_SCHEMA).write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true").save(table_path("ops", "file_inventory")))


# ----------------------------------------------------------------------------- manifest

def reconcile_manifest(spark: SparkSession, inv: pd.DataFrame, run: Run, log=print) -> None:
    """What the ingestion job says it wrote vs what we can read."""
    cols = ["feed", "partition", "file_count", "row_count", "bytes"]
    man, manifest_ok = pd.DataFrame(columns=cols), True
    if not MANIFEST.exists():
        manifest_ok = False
        run.issue("bronze", "MANIFEST_MISSING", "WARN", obj=str(MANIFEST),
                  action="continuing without manifest reconciliation; partitions are marked NO_MANIFEST",
                  log=log)
    else:
        try:
            man = pd.read_csv(MANIFEST)
            missing = set(cols) - set(man.columns)
            if missing:
                raise ValueError(f"missing columns {sorted(missing)}")
        except Exception as e:  # noqa: BLE001
            manifest_ok, man = False, pd.DataFrame(columns=cols)
            run.issue("bronze", "MANIFEST_UNREADABLE", "WARN", obj=str(MANIFEST),
                      action="continuing without manifest reconciliation", detail=str(e)[:300], log=log)

    got = (inv.assign(readable_i=inv["readable"].astype(bool).astype(int),
                      rows_i=inv["row_count"].fillna(0).astype("int64"))
           .groupby(["feed", "partition"])
           .agg(files_found=("file_path", "count"), files_readable=("readable_i", "sum"),
                rows_readable=("rows_i", "sum"), bytes_found=("bytes", "sum"))
           .reset_index())
    m = man[cols].rename(columns={"file_count": "files_expected", "row_count": "rows_expected",
                                  "bytes": "bytes_expected"})
    rec = m.merge(got, on=["feed", "partition"], how="outer")
    for c in ["files_expected", "rows_expected", "bytes_expected", "files_found",
              "files_readable", "rows_readable", "bytes_found"]:
        rec[c] = pd.to_numeric(rec[c], errors="coerce").fillna(0).astype("int64")
    rec["partition_date"] = rec["partition"].str.split("=").str[1]
    in_manifest = rec["feed"].isin(man["feed"].unique())
    rec["status"] = "OK"
    rec.loc[rec["files_found"] == 0, "status"] = "MISSING_PARTITION"
    rec.loc[(rec["files_expected"] == 0) & (rec["files_found"] > 0), "status"] = "NOT_IN_MANIFEST"
    rec.loc[(rec["status"] == "OK") & (rec["files_readable"] < rec["files_found"]), "status"] = "UNREADABLE_FILE"
    rec.loc[(rec["status"] == "OK") & (rec["rows_readable"] != rec["rows_expected"]) & in_manifest,
            "status"] = "ROW_COUNT_MISMATCH"
    rec.loc[(rec["status"] == "OK") & (rec["bytes_found"] != rec["bytes_expected"]) & in_manifest,
            "status"] = "BYTE_COUNT_MISMATCH"
    # ERP feeds are not in the manifest at all; that is a finding, not an error.
    rec.loc[~in_manifest, "status"] = "NO_MANIFEST_COVERAGE" if manifest_ok else "NO_MANIFEST"
    rec["rows_unaccounted"] = (rec["rows_expected"] - rec["rows_readable"]).clip(lower=0)
    rec["checked_at"] = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    schema = T.StructType(
        [T.StructField(c, T.StringType()) for c in ["feed", "partition"]]
        + [T.StructField(c, T.LongType()) for c in ["files_expected", "rows_expected", "bytes_expected",
                                                    "files_found", "files_readable", "rows_readable",
                                                    "bytes_found"]]
        + [T.StructField("partition_date", T.StringType()), T.StructField("status", T.StringType()),
           T.StructField("rows_unaccounted", T.LongType()), T.StructField("checked_at", T.TimestampType())])
    recs = pandas_rows(rec, schema)
    spark.createDataFrame(recs, schema).write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true").save(table_path("ops", "manifest_reconciliation"))


# ----------------------------------------------------------------------------- landing

def _spark_types(df) -> dict[str, str]:
    return {f.name: f.dataType.simpleString() for f in df.schema.fields}


def _contract_ddl(feed: str, part_col: str) -> str:
    cols = [f"`{c}` {t}" for c, t in CONTRACT[feed].items()]
    cols += [f"`{part_col}` string", "_source_file string", "_source_row bigint",
             "_ingested_at timestamp", "_run_id string", "_rescued_data string"]
    return ", ".join(cols)


def _create_empty(spark: SparkSession, feed: str, part_col: str) -> None:
    (spark.createDataFrame([], _contract_ddl(feed, part_col)).write.format("delta")
     .mode("overwrite").option("overwriteSchema", "true").partitionBy(part_col)
     .save(table_path("bronze", feed)))


def land_feed(spark: SparkSession, feed: str, inv: pd.DataFrame, run: Run, full_refresh: bool,
              log=print) -> int:
    rel, part_col = FEEDS[feed]
    mode = FEED_LOAD_MODE.get(feed, "full")
    exists = table_exists("bronze", feed)
    incremental = mode == "incremental" and exists and not full_refresh
    finv = inv[(inv["feed"] == feed) & inv["readable"].astype(bool)]
    # Not yet loaded: new, changed, or left over from a run where this feed failed.
    todo = finv[finv["loaded_run"].isna()] if incremental else finv
    label = "incremental" if incremental else ("full" if mode == "full" else "full (initial load)")

    if finv.empty:
        if not exists:
            _create_empty(spark, feed, part_col)
            run.issue("bronze", "FEED_EMPTY_TABLE_CREATED", "WARN", feed=feed,
                      action="created an empty bronze table from the contract so downstream steps run", log=log)
        run.step("bronze", f"bronze.{feed}", label, "SKIPPED", 0, detail="no readable files")
        return 0
    if mode == "full" and exists and not full_refresh:
        # Overwrite only when the feed's files differ from the ones the table holds.
        allf = inv[inv["feed"] == feed]
        same = ((allf["change"] == "unchanged").all() and finv["loaded_run"].notna().all()
                and feed not in inv.attrs.get("feeds_with_removed_files", set()))
        if same:
            run.step("bronze", f"bronze.{feed}", "full", "NO_CHANGE", 0, detail="files unchanged")
            log(f"  bronze.{feed:<24} {'files unchanged':>12}  [full: not rewritten]")
            return 0
    if todo.empty:
        run.step("bronze", f"bronze.{feed}", label, "NO_CHANGE", 0)
        log(f"  bronze.{feed:<24} {'no new files':>12}")
        return 0

    contract = CONTRACT.get(feed, {})
    existing = (_spark_types(spark.read.format("delta").load(table_path("bronze", feed)))
                if incremental else {})
    base = str(RAW_DIR / rel)

    # One Spark read per distinct file schema: a mixed read would fail on a type
    # conflict, and would hide which files carried which type.
    groups = []
    for sig, g in todo.groupby("schema_sig"):
        files = g["file_path"].tolist()
        df = spark.read.option("basePath", base).parquet(*files)
        # Same name in a different case or with stray spaces is the contract column.
        lower = {c.lower(): c for c in contract}
        renames = {}
        for col in df.columns:
            if col == part_col or col in contract:
                continue
            key = col.strip().lower()
            if key in lower and lower[key] not in df.columns:
                renames[col] = lower[key]
        for old, new in renames.items():
            df = df.withColumnRenamed(old, new)
            run.issue("bronze", "COLUMN_NAME_CASE", "WARN", feed=feed, column=new,
                      rows=int(g["row_count"].sum()),
                      action=f"'{old}' read as contract column '{new}' (same name, different case/spacing)",
                      detail=f"{len(files)} file(s)", log=log)
        groups.append((files, g, df))

    # Target type per column: contract, else what bronze already holds, else a
    # safe choice across every file group in this batch.
    seen: dict[str, Counter] = defaultdict(Counter)
    for files, g, df in groups:
        for c, t in _spark_types(df).items():
            if c != part_col:
                seen[c][t] += len(files)
    target = {}
    for c, types in seen.items():
        target[c] = choose_target_type(dict(types), contract.get(c), existing.get(c))

    frames, loaded_rows = [], 0
    for files, g, df in groups:
        types = _spark_types(df)
        select, rescue = [], []
        for c in df.columns:
            if c == part_col:
                continue
            src, (tgt, why) = types[c], target[c]
            if src == tgt:
                select.append(F.col(f"`{c}`"))
                continue
            value_sql, ok_sql = lossless_cast_sql(c, src, tgt)
            lossy = df.where(f"NOT ({ok_sql})").count() if ok_sql != "TRUE" else 0
            select.append(F.expr(value_sql).alias(c))
            if lossy:
                rescue.append((c, ok_sql))
                run.issue("bronze", "TYPE_CONFLICT", "WARN", feed=feed, column=c, rows=lossy,
                          action=f"{src} cast to {tgt} ({why}) where the value is unchanged; "
                                 f"{lossy:,} value(s) that would change kept as text in _rescued_data, "
                                 f"column NULL there",
                          detail=f"{len(files)} file(s), e.g. {files[0]}", log=log)
            else:
                run.issue("bronze", "TYPE_CAST_LOSSLESS", "INFO", feed=feed, column=c,
                          rows=int(g["row_count"].sum()),
                          action=f"{src} cast to {tgt} ({why}); every value represents the same information",
                          detail=f"{len(files)} file(s)", log=log)
        if rescue:
            pairs = ", ".join(f"'{c}', CASE WHEN NOT ({ok}) THEN CAST(`{c}` AS STRING) END" for c, ok in rescue)
            rescued = F.expr(f"nullif(to_json(map_filter(map({pairs}), (k, v) -> v IS NOT NULL)), '{{}}')")
        else:
            rescued = F.lit(None).cast("string")
        out = df.select(
            *select,
            F.col(part_col).cast("string").alias(part_col),
            F.col("_metadata.file_path").alias("_source_file"),
            F.col("_metadata.row_index").alias("_source_row"),
            F.lit(dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)).cast("timestamp").alias("_ingested_at"),
            F.lit(run.run_id).alias("_run_id"),
            rescued.alias("_rescued_data"))
        frames.append(out)
        loaded_rows += int(g["row_count"].sum())

    batch = frames[0]
    for f in frames[1:]:
        batch = batch.unionByName(f, allowMissingColumns=True)

    path = table_path("bronze", feed)
    if incremental:
        changed = todo[todo["change"] == "changed"]["file_path"].tolist()
        if changed:
            from delta.tables import DeltaTable
            cond = " OR ".join(f"_source_file LIKE '%{p}'" for p in changed)
            DeltaTable.forPath(spark, path).delete(cond)
        (batch.write.format("delta").mode("append").option("mergeSchema", "true")
         .partitionBy(part_col).save(path))
    else:
        (batch.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
         .partitionBy(part_col).save(path))
    inv.loc[inv["file_path"].isin(todo["file_path"]), "loaded_run"] = run.run_id
    run.step("bronze", f"bronze.{feed}", label, "OK", loaded_rows,
             detail=f"{len(todo):,} file(s) in {len(groups)} schema group(s)")
    log(f"  bronze.{feed:<24} {loaded_rows:>12,} rows from {len(todo):,} files  [{label}]")
    return loaded_rows


def land_reference(spark: SparkSession, run: Run, full_refresh: bool = False, log=print) -> None:
    present = {p.stem: p for p in sorted(Path(REF_DIR).glob("*.csv"))} if REF_DIR.is_dir() else {}
    state = load_state()
    sig = {"files": {n: [p.stat().st_size, p.stat().st_mtime_ns] for n, p in present.items()},
           "contract": {k: list(v) for k, v in REFERENCE.items()}}
    # A missing file is reported every run, so only skip when all are present.
    if (not full_refresh and state.get("inputs", {}).get("bronze/reference") == sig
            and set(REFERENCE) <= set(present)
            and all(table_exists("bronze", f"ref_{n}") for n in set(REFERENCE) | set(present))):
        run.step("bronze", "bronze.ref_*", "full", "NO_CHANGE", 0, detail="files unchanged")
        log("  bronze.ref_* reference tables        files unchanged  [full: not rewritten]")
        return
    if not REF_DIR.is_dir():
        run.issue("bronze", "REFERENCE_FOLDER_MISSING", "WARN", obj=str(REF_DIR),
                  action="reference tables kept from the last run, or created empty", log=log)
    for name in sorted(set(REFERENCE) | set(present)):
        tname = f"ref_{name}"
        expected = REFERENCE.get(name, [])
        if name not in present:
            if table_exists("bronze", tname):
                run.issue("bronze", "REFERENCE_FILE_MISSING", "WARN", obj=f"{name}.csv",
                          action="kept last loaded version", log=log)
            else:
                ddl = ", ".join(f"`{c}` string" for c in expected) + ", _source_file string, _ingested_at timestamp"
                spark.createDataFrame([], ddl).write.format("delta").mode("overwrite").save(
                    table_path("bronze", tname))
                run.issue("bronze", "REFERENCE_FILE_MISSING", "WARN", obj=f"{name}.csv",
                          action="created empty table from the contract; dependent numbers will be blank",
                          log=log)
            continue
        csv = present[name]
        df = spark.read.option("header", "true").option("inferSchema", "true").csv(str(csv))
        missing = [c for c in expected if c not in df.columns]
        for c in missing:
            df = df.withColumn(c, F.lit(None).cast("string"))
        if missing:
            run.issue("bronze", "COLUMN_MISSING", "WARN", obj=f"{name}.csv", column=",".join(missing),
                      action="read as NULL", log=log)
        (df.withColumn("_source_file", F.lit(str(csv)))
           .withColumn("_ingested_at", F.lit(dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)).cast("timestamp"))
           .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
           .save(table_path("bronze", tname)))
    state = load_state()   # re-read: other stages may have saved since
    state.setdefault("inputs", {})["bronze/reference"] = sig
    save_state(state)
    log("  bronze.ref_* reference tables landed")


def run(spark: SparkSession, run: Run, full_refresh: bool = False, log=print) -> None:
    inv = inventory_files(spark, run, full_refresh, log)
    reconcile_manifest(spark, inv, run, log)
    for feed in FEEDS:
        try:
            land_feed(spark, feed, inv, run, full_refresh, log)
        except Exception as e:  # noqa: BLE001 - one feed failing must not stop the others
            run.issue("bronze", "FEED_LOAD_FAILED", "ERROR", feed=feed,
                      action="feed skipped this run; existing bronze data kept",
                      detail=f"{type(e).__name__}: {str(e)[:500]}", log=log)
            run.step("bronze", f"bronze.{feed}", "-", "FAILED", detail=str(e)[:500])
    save_inventory(spark, inv)
    land_reference(spark, run, full_refresh, log)
