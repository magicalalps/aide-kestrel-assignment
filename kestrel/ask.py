"""Ask-anything over the governed layer, with every query shown.

Design (the CFO: "if it cannot show me the query it ran, I am not interested"):

  * Claude never sees raw data it was not given and never writes to anything.
    It has two tools: run a vetted library query, or run a read-only SELECT
    against gold.* / ops.* only. bronze and silver are out of reach, so answers
    always use governed definitions (dedup, IST dating, unit fixes...).
  * Every statement Claude asks to run is checked here, executed here, and
    recorded in the transcript; the UI shows each one verbatim with its result.
  * The KPI catalogue and table schemas are the system prompt, so Claude
    answers with the business definition and its caveats, and says so when a
    question cannot be answered from the data (e.g. cold chain by carrier).

A manual tool loop (not the SDK tool runner) is used deliberately: we need to
intercept, validate and log each SQL statement before it runs.
"""
from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field

import yaml

from . import library
from .config import CATALOGUE

MODEL = os.environ.get("KESTREL_ASK_MODEL", "claude-opus-5-5")
MAX_TURNS = 12
ROW_LIMIT = 200
ALLOWED_SCHEMAS = {"gold", "ops"}
# Three rules, applied to the query with string literals blanked out:
#   1. no write / DDL / session command keyword anywhere
#   2. no direct file access (parquet.`/path`, read_files(...), reflection functions)
#   3. every schema-qualified table is gold.* or ops.*
FORBIDDEN_WORDS = re.compile(
    r"\b(insert|update|delete|merge|drop|create|alter|truncate|grant|revoke|refresh|msck|"
    r"vacuum|optimize|restore|call|clone|convert|uncache|cache\s+table|set\s+var)\b", re.I)
FILE_ACCESS = re.compile(
    r"\b(parquet|delta|csv|json|text|orc|avro|binaryfile)\s*\.\s*`|\b(read_files|reflect|java_method)\s*\(", re.I)
BLOCKED_SCHEMAS = {"bronze", "silver", "_warehouse", "spark_catalog", "default", "global_temp"}


class SqlRejected(ValueError):
    pass


def check_sql(sql: str) -> str:
    """Return a safe, row-limited query or raise SqlRejected with the reason."""
    s = sql.strip().rstrip(";").strip()
    if ";" in s:
        raise SqlRejected("only one statement is allowed")
    if not re.match(r"^(select|with)\b", s, re.I):
        raise SqlRejected("only SELECT / WITH queries are allowed")
    bare = re.sub(r"'(?:[^']|'')*'", "''", s)
    if m := FORBIDDEN_WORDS.search(bare):
        raise SqlRejected(f"'{m.group(1)}' is not allowed in a read-only query")
    if m := FILE_ACCESS.search(bare):
        raise SqlRejected("direct file access is not allowed; query gold.* or ops.* tables")
    for schema in re.findall(r"\b([a-z_][a-z0-9_]*)\s*\.\s*[a-z_][a-z0-9_]*\b", bare, re.I):
        if schema.lower() in BLOCKED_SCHEMAS:
            raise SqlRejected(f"schema '{schema}' is not exposed; use gold.* or ops.*")
    # Wrapping in a subquery also guarantees the statement parses as a query.
    return f"SELECT * FROM (\n{s}\n) AS q LIMIT {ROW_LIMIT}"


def schema_text(spark) -> str:
    lines = []
    for schema in sorted(ALLOWED_SCHEMAS):
        for row in sorted(spark.sql(f"SHOW TABLES IN {schema}").collect(), key=lambda r: r.tableName):
            cols = spark.sql(f"DESCRIBE TABLE {schema}.{row.tableName}").collect()
            cols = [f"{c.col_name} {c.data_type}" for c in cols
                    if c.col_name and not c.col_name.startswith("#") and c.data_type]
            seen, uniq = set(), []
            for c in cols:
                if c not in seen:
                    seen.add(c)
                    uniq.append(c)
            lines.append(f"{schema}.{row.tableName}({', '.join(uniq)})")
    return "\n".join(lines)


def library_text() -> str:
    out = []
    for q in library.load_all():
        ps = "; ".join(f"{p.name} ({p.type}, default '{p.default}'): {p.help}" for p in q.params) or "none"
        out.append(f"- {q.id}: {q.title}. Answers: {q.answers}. KPIs: {', '.join(q.kpis)}. Params: {ps}")
    return "\n".join(out)


SYSTEM_TEMPLATE = """You answer business questions for Kestrel Provisions, a food distributor in India, \
using its governed analytical layer (Spark SQL over Delta tables). The Group CFO's rule: every number \
must be traceable to the query that produced it.

How to work:
1. Find the KPI in the catalogue that matches the question and use its definition, grain, filters and \
caveats. Do not invent a different definition. If none fits, say so and say what you used instead.
2. Prefer run_library_query when a library query answers the question; its SQL is reviewed. Otherwise \
write a read-only Spark SQL query with run_sql against gold.* and ops.* tables only (bronze and silver \
are not available, by design).
3. If the data cannot answer the question (for example, cold chain by carrier: there is no carrier link), \
say so plainly and offer the closest answerable cut. Never fabricate.
4. Final answer: lead with the number(s), then one or two sentences of interpretation, then the KPI id(s) \
used with their status and any limitation that materially affects this answer. Use INR crore \
(1 crore = 1e7) for large money values. Do not repeat the SQL in the answer; the user is shown \
every query you ran.

Conventions: business dates are IST. Fiscal year runs April-March (FY27 = Apr 2026-Mar 2027, Q1 = Apr-Jun). \
Reporting weeks run Thursday-Wednesday, labelled by the Wednesday. Channel = ERP outlet classification \
at time of sale (till_channel is what the till said). Data covers 2025-01-01 to 2026-06-30; "last month" \
means the last complete month in the data, not today's calendar.

<kpi_catalogue>
{catalogue}
</kpi_catalogue>

<query_library>
{library}
</query_library>

<tables>
{schemas}
</tables>"""

TOOLS = [
    {
        "name": "run_library_query",
        "description": "Run a reviewed query from the SQL library by id with optional parameters. "
                       "Prefer this when a library query answers the question.",
        "input_schema": {
            "type": "object",
            "properties": {
                "query_id": {"type": "string", "description": "Library id, e.g. sales/gross_sales_by_channel_quarter"},
                "params": {"type": "object", "description": "Parameter name to string value. Omit for defaults.",
                           "additionalProperties": {"type": "string"}},
                "purpose": {"type": "string", "description": "One sentence: what this query is for."},
            },
            "required": ["query_id", "purpose"],
        },
    },
    {
        "name": "run_sql",
        "description": "Run one read-only Spark SQL SELECT against gold.* and ops.* tables. Results are "
                       f"capped at {ROW_LIMIT} rows; aggregate in SQL rather than fetching detail rows.",
        "input_schema": {
            "type": "object",
            "properties": {
                "sql": {"type": "string", "description": "A single SELECT or WITH query, Spark SQL dialect."},
                "purpose": {"type": "string", "description": "One sentence: what this query is for."},
            },
            "required": ["sql", "purpose"],
        },
    },
]


@dataclass
class Step:
    tool: str
    purpose: str
    sql: str
    query_id: str | None = None
    params: dict | None = None
    columns: list[str] = field(default_factory=list)
    rows: list[list] = field(default_factory=list)
    row_count: int = 0
    error: str | None = None


@dataclass
class Answer:
    question: str
    text: str
    steps: list[Step]
    stop_reason: str
    model: str


def _rows_to_text(cols, rows, total) -> str:
    out = [" | ".join(cols)] + [" | ".join("" if v is None else str(v) for v in r) for r in rows[:60]]
    more = f"\n({total} rows; first 60 shown)" if total > 60 else f"\n({total} rows)"
    return "\n".join(out) + more


class Asker:
    def __init__(self, spark, client=None):
        import anthropic
        self.spark = spark
        self.client = client or anthropic.Anthropic()
        cat = yaml.safe_load(CATALOGUE.read_text())
        self.system = SYSTEM_TEMPLATE.format(
            catalogue=yaml.safe_dump(cat, sort_keys=False, width=120),
            library=library_text(),
            schemas=schema_text(spark),
        )

    def _execute(self, name: str, args: dict) -> tuple[Step, str]:
        purpose = str(args.get("purpose", ""))
        if name == "run_library_query":
            qid, params = str(args.get("query_id", "")), args.get("params") or {}
            step = Step("library", purpose, "", query_id=qid, params=params)
            try:
                q = library.get(qid)
                step.sql = q.render({k: str(v) for k, v in params.items()})
                to_run = f"SELECT * FROM (\n{step.sql}\n) AS q LIMIT {ROW_LIMIT}"
            except Exception as e:  # noqa: BLE001
                step.error = str(e)
                return step, f"ERROR: {e}"
        elif name == "run_sql":
            step = Step("sql", purpose, str(args.get("sql", "")))
            try:
                to_run = check_sql(step.sql)
            except SqlRejected as e:
                step.error = f"rejected: {e}"
                return step, f"ERROR: query rejected by the read-only guard: {e}"
        else:
            step = Step(name, purpose, "")
            step.error = "unknown tool"
            return step, "ERROR: unknown tool"
        try:
            df = self.spark.sql(to_run)
            rows = df.collect()
            step.columns = df.columns
            step.rows = [list(r) for r in rows]
            step.row_count = len(rows)
            return step, _rows_to_text(step.columns, step.rows, step.row_count)
        except Exception as e:  # noqa: BLE001
            step.error = str(e).splitlines()[0][:500]
            return step, f"ERROR: {step.error}"

    def ask(self, question: str, on_step=None) -> Answer:
        import anthropic
        messages = [{"role": "user", "content": question}]
        steps: list[Step] = []
        response = None
        for _ in range(MAX_TURNS):
            response = self.client.beta.messages.create(
                model=MODEL,
                max_tokens=16000,
                system=[{"type": "text", "text": self.system, "cache_control": {"type": "ephemeral"}}],
                tools=TOOLS,
                messages=messages,
                output_config={"effort": "high"},
                # On a policy decline, the API re-runs the request on a fallback model.
                betas=["server-side-fallback-2026-07-01"],
                fallbacks="default",
            )
            if response.stop_reason in ("refusal", "max_tokens"):
                break
            if response.stop_reason == "pause_turn":
                messages.append({"role": "assistant", "content": response.content})
                continue
            tool_uses = [b for b in response.content if b.type == "tool_use"]
            if not tool_uses:
                break
            messages.append({"role": "assistant", "content": response.content})
            results = []
            for tu in tool_uses:
                args = tu.input if isinstance(tu.input, dict) else json.loads(tu.input or "{}")
                step, text = self._execute(tu.name, args)
                steps.append(step)
                if on_step:
                    on_step(step)
                results.append({"type": "tool_result", "tool_use_id": tu.id, "content": text,
                                **({"is_error": True} if step.error else {})})
            messages.append({"role": "user", "content": results})
        text = "".join(b.text for b in (response.content if response else []) if b.type == "text")
        stop = response.stop_reason if response else "none"
        if stop == "refusal":
            text = text or "The model declined to answer this question."
        elif stop == "max_tokens":
            text = (text + "\n\n[Answer truncated at the output limit.]").strip()
        elif not text:
            text = "No answer was produced within the step limit; the queries run so far are shown below."
        return Answer(question, text, steps, stop, getattr(response, "model", MODEL))


def cli(question: str) -> int:
    from .envfile import load_env
    from .spark import get_spark
    load_env()
    if not (os.environ.get("ANTHROPIC_API_KEY") or os.environ.get("ANTHROPIC_AUTH_TOKEN")):
        print("Set ANTHROPIC_API_KEY (or run `ant auth login`) to use ask.")
    asker = Asker(get_spark("kestrel-ask"))

    def show(step: Step):
        label = f"library {step.query_id} {step.params or ''}" if step.tool == "library" else "sql"
        print(f"\n--- query ({label}): {step.purpose}\n{step.sql}")
        print(f"    -> {'ERROR ' + step.error if step.error else f'{step.row_count} rows'}")

    ans = asker.ask(question, on_step=show)
    print(f"\n=== answer ({ans.model}, {len(ans.steps)} queries)\n{ans.text}")
    return 0
