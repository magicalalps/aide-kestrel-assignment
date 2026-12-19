"""Pipeline entry point.

    uv run kestrel run                  # bronze -> silver -> [checks] -> gold -> checks -> docs
    uv run kestrel run --full-refresh   # rebuild every table from all raw files
    uv run kestrel run --from silver
    uv run kestrel run --strict         # exit 1 if an ERROR check failed (the run still completes)
    uv run kestrel check                # data-quality checks only
    uv run kestrel docs                 # regenerate docs/KPI_CATALOGUE.md
    uv run kestrel sql "SELECT ..."
    uv run kestrel q list | show <id> | run <id> -p name=value
    uv run kestrel test-library         # every library query runs with defaults
    uv run kestrel ask "Gross sales by channel last quarter?"

The pipeline never stops on bad data: it quarantines and reports (see
kestrel.pipeline). Transaction feeds load incrementally; master and reference
data are overwritten (config.FEED_LOAD_MODE).
"""
from __future__ import annotations

import argparse
import sys
import time

from .config import RAW_DIR, STATE_FILE

STAGES = ["bronze", "silver", "gold", "check", "docs"]


def cmd_run(args) -> int:
    from .issues import Run
    from .spark import get_spark, register_tables
    from . import bronze, checks, pipeline, staging

    if not RAW_DIR.exists():
        print(f"WARNING: raw data not found at {RAW_DIR}. Set KESTREL_DATA_DIR to the shipped dataset, or\n"
              f"copy the assignment's generate_dataset.py here and run:\n"
              f"  uv run python generate_dataset.py --scale 1 --out data\n"
              f"Continuing: every feed will be reported missing.", file=sys.stderr)
    full = args.full_refresh
    if not full and not STATE_FILE.exists():
        full = True
        print("No pipeline state found (first run, or lakehouse built by an older version): full refresh.")
    run = Run(full_refresh=full)
    spark = get_spark("kestrel-pipeline")
    start = STAGES.index(args.from_stage)
    t0 = time.time()
    failed_checks: list[str] = []
    print(f"run {run.run_id}  mode={'full refresh' if full else 'incremental'}")
    views_ready = False
    for stage in STAGES[start:]:
        print(f"[{stage}]")
        ts = time.time()
        try:
            if stage == "bronze":
                bronze.run(spark, run, full)
                register_tables(spark)
            elif stage == "silver":
                staging.decide_mappings(spark, run)
                staging.register_views(spark)
                views_ready = True
                pipeline.run_silver(spark, run)
                try:
                    run.flush(spark)   # the silver checks read this run's issue log
                except Exception as e:  # noqa: BLE001
                    print(f"  could not write issue log: {e}", file=sys.stderr)
                print("[check: silver, before gold]")
                failed_checks += checks.run(spark, stage="silver", run_id=run.run_id)
            elif stage == "gold":
                if not views_ready:
                    staging.register_views(spark)
                    views_ready = True
                pipeline.run_gold(spark, run)
            elif stage == "check":
                if not views_ready:
                    staging.register_views(spark)
                    views_ready = True
                failed_checks += checks.run(spark, stage="gold", run_id=run.run_id,
                                            replace=False)
            elif stage == "docs":
                from . import catalogue
                catalogue.render()
        except Exception as e:  # noqa: BLE001 - a stage failing is reported; later stages still run
            run.issue(stage, "STAGE_FAILED", "ERROR", action="stage stopped; later stages run on what exists",
                      detail=f"{type(e).__name__}: {str(e)[:800]}")
            run.step(stage, stage, "-", "FAILED", None, time.time() - ts, str(e)[:800])
        try:
            run.flush(spark)
        except Exception as e:  # noqa: BLE001
            print(f"  could not write issue log: {e}", file=sys.stderr)

    print(f"[summary] run {run.run_id}")
    print(f"  issues: {run.counts.get('ERROR', 0)} ERROR, {run.counts.get('WARN', 0)} WARN, "
          f"{run.counts.get('INFO', 0)} INFO   -> ops.pipeline_issues")
    print(f"  ERROR checks failed: {len(failed_checks)}{': ' + ', '.join(failed_checks) if failed_checks else ''}"
          f"   -> ops.dq_results")
    print("  quarantined rows: ops.quarantine_summary; per-step modes: ops.run_log")
    print(f"done in {time.time() - t0:.0f}s")
    if args.strict and (failed_checks or run.counts.get("ERROR", 0)):
        return 1
    return 0


def cmd_check(args) -> int:
    from .spark import get_spark
    from . import checks, staging
    spark = get_spark("kestrel-check")
    staging.register_views(spark)
    failed = checks.run(spark)
    return 1 if failed and args.strict else 0


def cmd_docs(args) -> int:
    from . import catalogue
    catalogue.render()
    return 0


def cmd_sql(args) -> int:
    from .spark import get_spark
    get_spark("kestrel-sql").sql(args.query).show(args.limit, truncate=False)
    return 0


def cmd_q(args) -> int:
    from . import library
    if args.action == "list":
        for q in library.load_all():
            ps = ", ".join(f"{p.name}={p.default or '<blank>'}" for p in q.params)
            print(f"{q.id:<52} {q.title}\n{'':<52} params: {ps or '-'}")
        return 0
    values = dict(kv.split("=", 1) for kv in (args.param or []))
    q = library.get(args.query_id)
    sql = q.render(values)
    if args.show_sql or args.action == "show":
        print(sql, "\n")
    if args.action == "run":
        from .spark import get_spark
        get_spark("kestrel-q").sql(sql).show(args.limit, truncate=False)
    return 0


def cmd_test_library(args) -> int:
    """Run every library query with default parameters; fail on any error."""
    from . import library
    from .spark import get_spark
    spark, failed = get_spark("kestrel-test"), []
    for q in library.load_all():
        try:
            n = len(spark.sql(q.render()).limit(1000).collect())
            print(f"  ok   {q.id:<52} {n:>5} rows")
        except Exception as e:  # noqa: BLE001
            failed.append(q.id)
            print(f"  FAIL {q.id:<52} {str(e).splitlines()[0][:150]}")
    return 1 if failed else 0


def cmd_ask(args) -> int:
    from . import ask
    return ask.cli(" ".join(args.question))


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="kestrel")
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="run the pipeline")
    r.add_argument("--from", dest="from_stage", choices=STAGES, default="bronze")
    r.add_argument("--full-refresh", action="store_true",
                   help="ignore what was loaded before: re-read every file and rebuild every table")
    r.add_argument("--strict", action="store_true",
                   help="exit 1 if an ERROR check failed or a step failed (the run still completes)")
    r.set_defaults(fn=cmd_run)
    c = sub.add_parser("check", help="run data-quality checks")
    c.add_argument("--strict", action="store_true", help="exit 1 if any ERROR check fails")
    c.set_defaults(fn=cmd_check)
    d = sub.add_parser("docs", help="render the KPI catalogue to markdown")
    d.set_defaults(fn=cmd_docs)
    s = sub.add_parser("sql", help="run ad-hoc Spark SQL against the lakehouse")
    s.add_argument("query")
    s.add_argument("--limit", type=int, default=50)
    s.set_defaults(fn=cmd_sql)
    q = sub.add_parser("q", help="query library: list | show | run")
    q.add_argument("action", choices=["list", "show", "run"])
    q.add_argument("query_id", nargs="?", help="e.g. sales/gross_sales_by_channel_quarter")
    q.add_argument("-p", "--param", action="append", help="name=value, repeatable")
    q.add_argument("--show-sql", action="store_true")
    q.add_argument("--limit", type=int, default=50)
    q.set_defaults(fn=cmd_q)
    t = sub.add_parser("test-library", help="run every library query with defaults")
    t.set_defaults(fn=cmd_test_library)
    a = sub.add_parser("ask", help="ask a question in plain English (needs ANTHROPIC_API_KEY)")
    a.add_argument("question", nargs="+")
    a.set_defaults(fn=cmd_ask)
    args = p.parse_args(argv)
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
