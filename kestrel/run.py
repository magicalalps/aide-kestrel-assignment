"""Pipeline entry point.

    uv run kestrel run            # bronze -> silver -> gold -> checks -> docs
    uv run kestrel run --from silver
    uv run kestrel check          # data-quality checks only
    uv run kestrel docs           # regenerate docs/KPI_CATALOGUE.md
    uv run kestrel sql "SELECT ..."
    uv run kestrel q list | show <id> | run <id> -p name=value
    uv run kestrel test-library   # every library query runs with defaults
    uv run kestrel ask "Gross sales by channel last quarter?"
"""
from __future__ import annotations

import argparse
import re
import sys
import time
from pathlib import Path

from .config import SQL_DIR, LAKE_DIR, RAW_DIR

STAGES = ["bronze", "silver", "gold", "check", "docs"]


def split_statements(sql: str) -> list[str]:
    # Strip line comments, then split on semicolons at end of line. Our SQL
    # never contains a literal ';' inside a string, which a check enforces.
    body = "\n".join(l for l in sql.splitlines() if not l.strip().startswith("--"))
    return [s.strip() for s in re.split(r";\s*\n", body + "\n") if s.strip()]


def run_sql_dir(spark, layer: str, log=print) -> None:
    for f in sorted((SQL_DIR / layer).glob("*.sql")):
        t = time.time()
        for stmt in split_statements(f.read_text()):
            spark.sql(stmt.replace("${lake}", str(LAKE_DIR)))
        log(f"  {layer}/{f.name:<40} {time.time() - t:6.1f}s")
    from .spark import register_tables
    register_tables(spark)


def cmd_run(args) -> int:
    if not RAW_DIR.exists():
        print(f"Raw data not found at {RAW_DIR}. Set KESTREL_DATA_DIR to the shipped dataset, or copy\n"
              f"the assignment's generate_dataset.py here and run:\n"
              f"  uv run python generate_dataset.py --scale 1 --out data", file=sys.stderr)
        return 2
    from .spark import get_spark
    spark = get_spark("kestrel-pipeline")
    start = STAGES.index(args.from_stage)
    t0 = time.time()
    for stage in STAGES[start:]:
        print(f"[{stage}]")
        if stage == "bronze":
            from . import bronze
            bronze.run(spark)
            from .spark import register_tables
            register_tables(spark)
        elif stage in ("silver", "gold"):
            run_sql_dir(spark, stage)
        elif stage == "check":
            from . import checks
            checks.run(spark)
        elif stage == "docs":
            from . import catalogue
            catalogue.render()
    print(f"done in {time.time() - t0:.0f}s")
    return 0


def cmd_check(args) -> int:
    from .spark import get_spark
    from . import checks
    failed = checks.run(get_spark("kestrel-check"))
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
