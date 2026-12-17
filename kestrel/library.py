"""SQL query library: discover, document, bind parameters, run.

Each file in sql/library/<domain>/*.sql starts with a header:

    -- title: Gross sales by channel for a fiscal quarter
    -- kpis: gross_sales, net_sales
    -- answers: Gross sales by channel for the last complete fiscal quarter
    -- param: fyq | fiscal_quarter | | Fiscal quarter, e.g. FY26-Q4. Blank = last complete quarter.

and references parameters as {{name}}.

Why not Spark's native `:name` parameter markers? Delta Lake 4.5's SQL parser
extension drops them on Spark 4.3 (UNBOUND_SQL_PARAMETER even for `SELECT :x`;
the same call works without the Delta extension). Until that is fixed we bind
ourselves: every parameter has a declared type, the value is validated against
it, and only then rendered as a SQL literal. Nothing unvalidated reaches SQL.
"""
from __future__ import annotations

import datetime as dt
import re
from dataclasses import dataclass, field
from pathlib import Path

from .config import SQL_DIR

LIB_DIR = SQL_DIR / "library"

# type -> (validator regex or None, renderer)
TYPES = {
    "date":           (r"^\d{4}-\d{2}-\d{2}$", lambda v: f"DATE'{dt.date.fromisoformat(v)}'"),
    "month":          (r"^\d{4}-(0[1-9]|1[0-2])$", lambda v: f"'{v}'"),
    "fiscal_quarter": (r"^FY\d{2}-Q[1-4]$", lambda v: f"'{v}'"),
    "int":            (r"^-?\d{1,9}$", lambda v: str(int(v))),
    "number":         (r"^-?\d{1,12}(\.\d{1,6})?$", lambda v: str(float(v))),
    "channel":        (r"^(GT|MT|HORECA|ECOM)$", lambda v: f"'{v}'"),
    "code":           (r"^[A-Za-z0-9_\-]{1,40}$", lambda v: f"'{v}'"),
    "bool":           (r"^(true|false)$", lambda v: v),
}


@dataclass
class Param:
    name: str
    type: str
    default: str
    help: str

    def render(self, value: str | None) -> str:
        v = (value if value is not None else self.default).strip()
        if v == "":
            return "NULL"
        pattern, fmt = TYPES[self.type]
        if pattern and not re.match(pattern, v):
            raise ValueError(f"parameter {self.name}={v!r} is not a valid {self.type}")
        return fmt(v)


@dataclass
class LibraryQuery:
    id: str            # domain/name
    domain: str
    path: Path
    title: str
    answers: str
    kpis: list[str]
    params: list[Param] = field(default_factory=list)
    body: str = ""

    def render(self, values: dict[str, str] | None = None) -> str:
        values = values or {}
        unknown = set(values) - {p.name for p in self.params}
        if unknown:
            raise ValueError(f"unknown parameter(s) for {self.id}: {sorted(unknown)}")
        sql = self.body
        for p in self.params:
            sql = sql.replace("{{" + p.name + "}}", p.render(values.get(p.name)))
        left = re.findall(r"\{\{(\w+)\}\}", sql)
        if left:
            raise ValueError(f"{self.id}: undeclared placeholders {left}")
        return sql.strip().rstrip(";")


def _parse(path: Path) -> LibraryQuery:
    text = path.read_text()
    meta, params, body_lines, in_header = {}, [], [], True
    for line in text.splitlines():
        m = re.match(r"^--\s*(title|kpis|answers|param):\s*(.*)$", line)
        if in_header and m:
            k, v = m.groups()
            if k == "param":
                parts = [x.strip() for x in v.split("|")]
                parts += [""] * (4 - len(parts))
                if parts[1] not in TYPES:
                    raise ValueError(f"{path}: unknown param type {parts[1]}")
                params.append(Param(parts[0], parts[1], parts[2], parts[3]))
            else:
                meta[k] = v.strip()
            continue
        if in_header and line.startswith("--"):
            body_lines.append(line)
            continue
        in_header = False
        body_lines.append(line)
    domain = path.parent.name
    return LibraryQuery(
        id=f"{domain}/{path.stem}", domain=domain, path=path,
        title=meta.get("title", path.stem), answers=meta.get("answers", ""),
        kpis=[k.strip() for k in meta.get("kpis", "").split(",") if k.strip()],
        params=params, body="\n".join(body_lines),
    )


def load_all() -> list[LibraryQuery]:
    return [_parse(p) for p in sorted(LIB_DIR.glob("*/*.sql"))]


def get(query_id: str) -> LibraryQuery:
    for q in load_all():
        if q.id == query_id or q.path.stem == query_id:
            return q
    raise KeyError(f"no library query {query_id!r}; try `kestrel q list`")


def run(spark, query_id: str, values: dict[str, str] | None = None):
    q = get(query_id)
    sql = q.render(values)
    return sql, spark.sql(sql)
