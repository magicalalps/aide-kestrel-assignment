"""Bronze: land raw Parquet into Delta, unchanged except for lineage columns.

Rules for this layer:
  * No business logic. No dedup, no type fixes, no renames. Bronze is the raw
    feed, queryable, with enough lineage to point at the exact source row.
  * Every file is inventoried and its footer checked *before* Spark touches it.
    An unreadable file is quarantined and recorded; it does not fail the run.
    (A whole-feed read with one truncated file kills the job, which is how the
    legacy script would have hidden the problem.)
  * Schema drift is absorbed with mergeSchema; resolving the drift is silver's job.

Lineage: every bronze row carries _source_file and _source_row (the row's
index within that file), so any number in gold can be traced to a byte range.
"""
from __future__ import annotations

import datetime as dt
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
from pyspark.sql import SparkSession, functions as F

from .config import RAW_DIR, MANIFEST, REF_DIR
from .spark import table_path

# feed name -> (relative dir, partition column)
FEEDS = {
    "pos_transactions": ("pos_transactions", "ingest_date"),
    "reefer_telemetry": ("reefer_telemetry", "dt"),
    "wms_scan_events": ("wms_scan_events", "dt"),
    "erp_outlet_master": ("erp_cdc/outlet_master", "extract_date"),
    "erp_product_master": ("erp_cdc/product_master", "extract_date"),
    "erp_sales_order_header": ("erp_cdc/sales_order_header", "extract_date"),
}


def inventory_files(spark: SparkSession, run_ts: dt.datetime) -> pd.DataFrame:
    """Walk the landing zone, open every footer, compare to the manifest."""
    rows = []
    for feed, (rel, part_col) in FEEDS.items():
        root = RAW_DIR / rel
        for f in sorted(root.glob(f"{part_col}=*/*.parquet")):
            rec = {
                "feed": feed,
                "partition": f.parent.name,
                "partition_date": f.parent.name.split("=", 1)[1],
                "file_path": str(f),
                "bytes": f.stat().st_size,
                "readable": True,
                "row_count": None,
                "n_columns": None,
                "error": None,
            }
            try:
                md = pq.ParquetFile(f).metadata
                rec["row_count"] = md.num_rows
                rec["n_columns"] = md.num_columns
            except Exception as e:  # noqa: BLE001 - any failure means quarantine
                rec["readable"] = False
                rec["error"] = f"{type(e).__name__}: {str(e)[:200]}"
            rows.append(rec)
    inv = pd.DataFrame(rows)
    inv["inventoried_at"] = run_ts
    sdf = spark.createDataFrame(inv)
    sdf.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        table_path("ops", "file_inventory"))

    # Manifest reconciliation: what the ingestion job says it wrote vs what we can read.
    man = pd.read_csv(MANIFEST)
    got = (inv.groupby(["feed", "partition"])
           .agg(files_found=("file_path", "count"),
                files_readable=("readable", "sum"),
                rows_readable=("row_count", "sum"),
                bytes_found=("bytes", "sum"))
           .reset_index())
    m = man.rename(columns={"file_count": "files_expected", "row_count": "rows_expected",
                            "bytes": "bytes_expected"})
    rec = m.merge(got, on=["feed", "partition"], how="outer")
    for c in ["files_expected", "rows_expected", "bytes_expected", "files_found",
              "files_readable", "rows_readable", "bytes_found"]:
        rec[c] = rec[c].fillna(0).astype("int64")
    rec["partition_date"] = rec["partition"].str.split("=").str[1]
    rec["status"] = "OK"
    rec.loc[rec["files_found"] == 0, "status"] = "MISSING_PARTITION"
    rec.loc[(rec["files_expected"] == 0) & (rec["files_found"] > 0), "status"] = "NOT_IN_MANIFEST"
    rec.loc[(rec["status"] == "OK") & (rec["files_readable"] < rec["files_found"]), "status"] = "UNREADABLE_FILE"
    rec.loc[(rec["status"] == "OK") & (rec["rows_readable"] != rec["rows_expected"])
            & rec["feed"].isin(man["feed"].unique()), "status"] = "ROW_COUNT_MISMATCH"
    rec.loc[(rec["status"] == "OK") & (rec["bytes_found"] != rec["bytes_expected"])
            & rec["feed"].isin(man["feed"].unique()), "status"] = "BYTE_COUNT_MISMATCH"
    # ERP feeds are not in the manifest at all; that is a finding, not an error.
    rec.loc[~rec["feed"].isin(man["feed"].unique()), "status"] = "NO_MANIFEST_COVERAGE"
    rec["rows_unaccounted"] = (rec["rows_expected"] - rec["rows_readable"]).clip(lower=0)
    rec["checked_at"] = run_ts
    spark.createDataFrame(rec).write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true").save(table_path("ops", "manifest_reconciliation"))
    return inv


def land_feed(spark: SparkSession, feed: str, files: list[str], run_ts: dt.datetime) -> int:
    rel, part_col = FEEDS[feed]
    base = str(RAW_DIR / rel)
    df = (spark.read.option("mergeSchema", "true").option("basePath", base)
          .parquet(*files)
          .select("*",
                  F.col("_metadata.file_path").alias("_source_file"),
                  F.col("_metadata.row_index").alias("_source_row"))
          .withColumn(part_col, F.col(part_col).cast("string"))
          .withColumn("_ingested_at", F.lit(run_ts)))
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .partitionBy(part_col).save(table_path("bronze", feed)))
    return spark.read.format("delta").load(table_path("bronze", feed)).count()


def land_reference(spark: SparkSession, run_ts: dt.datetime) -> None:
    for csv in sorted(Path(REF_DIR).glob("*.csv")):
        df = (spark.read.option("header", "true").option("inferSchema", "true").csv(str(csv))
              .withColumn("_source_file", F.lit(str(csv)))
              .withColumn("_ingested_at", F.lit(run_ts)))
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
            table_path("bronze", f"ref_{csv.stem}"))


def run(spark: SparkSession, log=print) -> None:
    run_ts = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    inv = inventory_files(spark, run_ts)
    bad = inv[~inv["readable"]]
    for _, r in bad.iterrows():
        log(f"  QUARANTINED {r['file_path']}: {r['error']}")
    for feed in FEEDS:
        files = inv[(inv["feed"] == feed) & inv["readable"]]["file_path"].tolist()
        n = land_feed(spark, feed, files, run_ts)
        log(f"  bronze.{feed:<24} {n:>12,} rows from {len(files):,} files")
    land_reference(spark, run_ts)
    log("  bronze.ref_* reference tables landed")
