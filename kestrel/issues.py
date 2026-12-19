"""Run context: the run id, the issue log and the step log.

The pipeline does not stop on bad data. It quarantines or works around it,
and writes down what it did here, so the problem is visible instead of fatal:

  ops.pipeline_issues  one row per problem found (append-only, every run)
  ops.run_log          one row per step: mode, rows touched, status (append-only)

Both are buffered in memory and flushed at the end of each stage, so a stage
that fails half way still leaves its issues behind.
"""
from __future__ import annotations

import datetime as dt
import json
from dataclasses import dataclass, field

from pyspark.sql import types as T

from .config import STATE_FILE
from .spark import table_path

ISSUE_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()),
    T.StructField("logged_at", T.TimestampType()),
    T.StructField("stage", T.StringType()),
    T.StructField("feed", T.StringType()),
    T.StructField("object", T.StringType()),
    T.StructField("column_name", T.StringType()),
    T.StructField("issue", T.StringType()),
    T.StructField("severity", T.StringType()),
    T.StructField("rows_affected", T.LongType()),
    T.StructField("action", T.StringType()),
    T.StructField("detail", T.StringType()),
])

RUN_LOG_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()),
    T.StructField("logged_at", T.TimestampType()),
    T.StructField("stage", T.StringType()),
    T.StructField("object", T.StringType()),
    T.StructField("mode", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("rows", T.LongType()),
    T.StructField("seconds", T.DoubleType()),
    T.StructField("detail", T.StringType()),
])


def new_run_id() -> str:
    # Sortable, so "rows loaded after run X" is a string comparison.
    return dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")


def _now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)


@dataclass
class Run:
    run_id: str = field(default_factory=new_run_id)
    full_refresh: bool = False
    issues: list[tuple] = field(default_factory=list)
    steps: list[tuple] = field(default_factory=list)
    counts: dict[str, int] = field(default_factory=lambda: {"ERROR": 0, "WARN": 0, "INFO": 0})

    def issue(self, stage: str, issue: str, severity: str, *, feed: str | None = None,
              obj: str | None = None, column: str | None = None, rows: int | None = None,
              action: str = "", detail: str = "", log=print) -> None:
        self.issues.append((self.run_id, _now(), stage, feed, obj, column, issue, severity,
                            None if rows is None else int(rows), action, detail[:2000]))
        self.counts[severity] = self.counts.get(severity, 0) + 1
        where = ".".join(x for x in (feed or obj, column) if x)
        n = f" ({rows:,} rows)" if rows is not None else ""
        log(f"  {severity:<5} {issue} {where}{n}: {action}{' | ' + detail if detail else ''}")

    def step(self, stage: str, obj: str, mode: str, status: str, rows: int | None = None,
             seconds: float = 0.0, detail: str = "") -> None:
        self.steps.append((self.run_id, _now(), stage, obj, mode, status,
                           None if rows is None else int(rows), float(round(seconds, 1)), detail[:2000]))

    def flush(self, spark) -> None:
        for rows, schema, name in ((self.issues, ISSUE_SCHEMA, "pipeline_issues"),
                                   (self.steps, RUN_LOG_SCHEMA, "run_log")):
            if rows:
                (spark.createDataFrame(rows, schema).write.format("delta").mode("append")
                 .option("mergeSchema", "true").save(table_path("ops", name)))
                rows.clear()


# ----------------------------------------------------------------------------- state
# Small key/value state between runs: watermarks (last run id each consumer has
# processed) and fingerprints of the inputs a derived table depends on. A JSON
# file is enough on one machine; on Databricks this would be a Delta table.

def load_state() -> dict:
    if STATE_FILE.exists():
        return json.loads(STATE_FILE.read_text())
    return {"watermarks": {}, "fingerprints": {}}


def save_state(state: dict) -> None:
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2, sort_keys=True))
    tmp.replace(STATE_FILE)
