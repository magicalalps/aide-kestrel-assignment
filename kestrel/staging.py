"""Staging: present each bronze feed to silver in its contract shape.

For every feed, `stg_<feed>` is a temp view over bronze with exactly the
contract columns (contracts.FEEDS), plus the lineage columns:

  * a contract column present in bronze is passed through;
  * a column under another name is folded in only if kestrel.schema judged it
    to carry the same information (decision recorded in ops.column_mapping);
  * a contract column that never arrived is NULL of the contract type;
  * any other column is left out of silver (it stays in bronze).

Every outcome is reported to ops.pipeline_issues, accepted or not.
Silver SQL reads stg_* views, never bronze tables directly, so a renamed or
missing column cannot crash silver.
"""
from __future__ import annotations

import datetime as dt

import pandas as pd
from pyspark.sql import SparkSession, functions as F, types as T

from .bronze import FEEDS as FEED_DIRS, LINEAGE
from .contracts import DECLARED_ALIASES, EXPECTED_ABSENT, FEEDS as CONTRACT
from .issues import Run
from .schema import Profile, family, is_numeric, judge_rename, lossless_cast_sql, names_related, value_shape
from .spark import table_exists, table_path

MAPPING_SCHEMA = T.StructType([
    T.StructField("feed", T.StringType()), T.StructField("variant_column", T.StringType()),
    T.StructField("variant_type", T.StringType()), T.StructField("contract_column", T.StringType()),
    T.StructField("decision", T.StringType()), T.StructField("rows_with_variant", T.LongType()),
    T.StructField("evidence", T.StringType()), T.StructField("decided_run", T.StringType()),
    T.StructField("decided_at", T.TimestampType()),
])


def _profile(df, col: str, typ: str) -> Profile:
    c = F.col(f"`{col}`")
    nn = df.where(c.isNotNull())
    if is_numeric(typ):
        r = nn.agg(F.count(c).alias("n"), F.min(c).alias("lo"), F.max(c).alias("hi"),
                   F.percentile_approx(c, 0.5).alias("med")).first()
        f = lambda v: None if v is None else float(v)  # noqa: E731
        return Profile(typ, int(r["n"]), f(r["lo"]), f(r["hi"]), f(r["med"]))
    n = nn.count()
    top = [str(r[0]) for r in nn.groupBy(c).count().orderBy(F.desc("count")).limit(200).collect()]
    return Profile(typ, n, top_values=frozenset(top), shapes=frozenset(value_shape(v) for v in top))


def decide_mappings(spark: SparkSession, run: Run, log=print) -> pd.DataFrame:
    """Judge every non-contract column in bronze; persist and report the verdicts."""
    decisions = []
    now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    for feed, contract in CONTRACT.items():
        if not table_exists("bronze", feed):
            continue
        part_col = FEED_DIRS[feed][1]
        df = spark.read.format("delta").load(table_path("bronze", feed))
        types = {f.name: f.dataType.simpleString() for f in df.schema.fields}
        extra = [c for c in df.columns if c not in contract and c not in LINEAGE and c != part_col]
        absent = [c for c in contract if c not in df.columns]
        declared = DECLARED_ALIASES.get(feed, {})
        taken: set[str] = set()
        for y in extra:
            # Candidates: contract columns with a related name, plus any contract
            # column that is entirely absent and of the same type family.
            cands = [x for x in contract if names_related(x, y)[0]]
            cands += [x for x in absent if x not in cands
                      and (family(contract[x]) == family(types[y]) or (is_numeric(contract[x]) and is_numeric(types[y])))]
            if declared.get(y):
                cands = [declared[y]] + [x for x in cands if x != declared[y]]
            yprof = _profile(df, y, types[y])
            verdict, chosen, tried = None, None, []
            for x in cands:
                xprof = (_profile(df, x, types[x]) if x in df.columns
                         else Profile(contract[x], 0))
                both = (df.where(F.col(f"`{x}`").isNotNull() & F.col(f"`{y}`").isNotNull()).count()
                        if x in df.columns else 0)
                v = judge_rename(x, contract[x], y, xprof, yprof, both, declared=declared.get(y) == x)
                tried.append(f"{x}: {v.reason}")
                if v.accepted:
                    verdict, chosen = v, x
                    break
            if chosen:
                taken.add(chosen)
                decisions.append((feed, y, types[y], chosen, "ACCEPTED", yprof.nonnull, verdict.reason, run.run_id, now))
                run.issue("staging", "COLUMN_RENAMED_MAPPED", "WARN", feed=feed, column=y, rows=yprof.nonnull,
                          action=f"column name differs from contract: '{y}' carries the same information "
                                 f"as '{chosen}' and is used for it in silver",
                          detail=verdict.reason, log=log)
            else:
                why = " || ".join(tried) if tried else "no contract column with a related name or matching type"
                decisions.append((feed, y, types[y], None, "REJECTED", yprof.nonnull, why, run.run_id, now))
                run.issue("staging", "COLUMN_UNEXPECTED_REJECTED", "WARN", feed=feed, column=y, rows=yprof.nonnull,
                          action=f"column name not in contract and not shown to be a renamed contract column: "
                                 f"kept in bronze, not used in silver",
                          detail=why, log=log)
        for x in absent:
            if x in taken:
                continue
            sev = "INFO" if x in EXPECTED_ABSENT.get(feed, set()) else "WARN"
            run.issue("staging", "COLUMN_MISSING", sev, feed=feed, column=x,
                      action="contract column absent from every file: read as NULL in silver", log=log)

    out = pd.DataFrame(decisions, columns=[f.name for f in MAPPING_SCHEMA])
    spark.createDataFrame(decisions, MAPPING_SCHEMA) \
        .write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(table_path("ops", "column_mapping"))
    _report_partial_columns(spark, run, out, log)
    return out


def _report_partial_columns(spark: SparkSession, run: Run, decisions: pd.DataFrame, log=print) -> None:
    """Contract columns missing from some files (not all) and not covered there by
    an accepted renamed column: reported per feed."""
    if not table_exists("ops", "file_inventory"):
        return
    inv_df = spark.read.format("delta").load(table_path("ops", "file_inventory"))
    if "schema_sig" not in inv_df.columns:   # inventory from an older pipeline version
        return
    inv = inv_df.where("readable").select("feed", "schema_sig").toPandas()
    for feed, g in inv.groupby("feed"):
        contract = CONTRACT.get(feed, {})
        acc = decisions[(decisions["feed"] == feed) & (decisions["decision"] == "ACCEPTED")]
        variants = {x: {v.lower() for v in acc[acc["contract_column"] == x]["variant_column"]} for x in contract}
        counts = {}
        for sig, n in g["schema_sig"].value_counts().items():
            names = {p.split(":", 1)[0].strip().lower() for p in (sig or "").split("|")}
            for x in contract:
                if x.lower() not in names and not (variants[x] & names):
                    counts[x] = counts.get(x, 0) + int(n)
        for x, n in counts.items():
            if n < len(g):
                sev = "INFO" if x in EXPECTED_ABSENT.get(feed, set()) else "WARN"
                run.issue("staging", "COLUMN_MISSING_IN_SOME_FILES", sev, feed=feed, column=x,
                          action="NULL in silver for rows from those files (unless a renamed column was mapped)",
                          detail=f"{n:,} of {len(g):,} files", log=log)


VIEW_SQL: dict[str, str] = {}   # feed -> the stg_ view's definition, part of downstream input signatures


def register_views(spark: SparkSession) -> None:
    """Create stg_<feed> views from bronze and the recorded mapping decisions."""
    accepted: dict[str, dict[str, list[tuple[str, str]]]] = {}
    if table_exists("ops", "column_mapping"):
        for r in (spark.read.format("delta").load(table_path("ops", "column_mapping"))
                  .where("decision = 'ACCEPTED'").collect()):
            accepted.setdefault(r.feed, {}).setdefault(r.contract_column, []).append(
                (r.variant_column, r.variant_type))
    for feed, contract in CONTRACT.items():
        part_col = FEED_DIRS[feed][1]
        if not table_exists("bronze", feed):
            continue
        df = spark.read.format("delta").load(table_path("bronze", feed))
        types = {f.name: f.dataType.simpleString() for f in df.schema.fields}
        cols = []
        for x, t in contract.items():
            srcs = []
            if x in types:
                srcs.append(lossless_cast_sql(x, types[x], t)[0])
            for y, yt in accepted.get(feed, {}).get(x, []):
                if y in types:
                    srcs.append(lossless_cast_sql(y, types[y], t)[0])
            if not srcs:
                cols.append(f"CAST(NULL AS {t}) AS `{x}`")
            elif len(srcs) == 1:
                cols.append(f"{srcs[0]} AS `{x}`")
            else:
                cols.append(f"coalesce({', '.join(srcs)}) AS `{x}`")
        meta = [f"`{c}`" if c in types else f"CAST(NULL AS STRING) AS `{c}`" for c in [part_col] + LINEAGE]
        VIEW_SQL[feed] = (f"CREATE OR REPLACE TEMP VIEW stg_{feed} AS SELECT {', '.join(cols + meta)} "
                          f"FROM delta.`{table_path('bronze', feed)}`")
        spark.sql(VIEW_SQL[feed])
