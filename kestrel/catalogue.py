"""Render catalogue/kpis.yml to docs/KPI_CATALOGUE.md and validate it.

Validation is the point: every KPI must name queries that exist in the library
and tables that the pipeline builds, so the catalogue cannot silently drift
away from the code."""
from __future__ import annotations

import re
import yaml

from .config import CATALOGUE, ROOT, SQL_DIR
from . import library

REQUIRED = ["id", "name", "domain", "status", "owner", "definition", "formula", "grain",
            "filters_exclusions", "source_feeds", "gold_tables", "queries", "limitations"]
STATUS_LABEL = {
    "governed": "Governed",
    "provisional": "Provisional: use with the stated caveat",
    "indicative": "Indicative: directional only",
    "not_fit": "Not fit for decisions: published to make the gap visible",
}


def load() -> dict:
    return yaml.safe_load(CATALOGUE.read_text())


def built_tables() -> set[str]:
    names = set()
    for f in SQL_DIR.glob("*/*.sql"):
        names |= set(re.findall(r"CREATE OR REPLACE TABLE (\w+\.\w+)", f.read_text()))
    names |= {"ops.file_inventory", "ops.manifest_reconciliation", "ops.dq_results", "ops.dq_results_history",
              "ops.pipeline_issues", "ops.run_log", "ops.column_mapping"}
    return names


def validate(cat: dict) -> list[str]:
    errors, ids = [], set()
    queries = {q.id for q in library.load_all()}
    tables = built_tables()
    for k in cat["kpis"]:
        for f in REQUIRED:
            if f not in k:
                errors.append(f"{k.get('id', '?')}: missing field {f}")
        if k["id"] in ids:
            errors.append(f"duplicate KPI id {k['id']}")
        ids.add(k["id"])
        if k["status"] not in STATUS_LABEL:
            errors.append(f"{k['id']}: unknown status {k['status']}")
        for q in k.get("queries", []):
            if q not in queries:
                errors.append(f"{k['id']}: query {q} not in sql/library")
        for t in k.get("gold_tables", []):
            if t not in tables:
                errors.append(f"{k['id']}: table {t} is not built by the pipeline")
    for q in library.load_all():
        for kid in q.kpis:
            if kid not in ids:
                errors.append(f"library {q.id}: references unknown KPI {kid}")
    return errors


def render() -> None:
    cat = load()
    errors = validate(cat)
    if errors:
        raise SystemExit("KPI catalogue invalid:\n  " + "\n  ".join(errors))
    out = ["# KPI Catalogue", "",
           "_Generated from `catalogue/kpis.yml` by `uv run kestrel docs`. Edit the YAML, not this file._", "",
           "## Conventions", ""]
    for k, v in cat["conventions"].items():
        out.append(f"- **{k.replace('_', ' ')}**: {v.strip()}")
    out += ["", "## Summary", "", "| KPI | Domain | Status | Owner |", "|---|---|---|---|"]
    for k in cat["kpis"]:
        out.append(f"| [{k['name']}](#{k['id']}) | {k['domain']} | {k['status']} | {k['owner']} |")
    domain = None
    for k in cat["kpis"]:
        if k["domain"] != domain:
            domain = k["domain"]
            out += ["", f"## {domain}"]
        out += ["", f"### <a id=\"{k['id']}\"></a>{k['name']}", "",
                f"**ID** `{k['id']}` · **Status** {STATUS_LABEL[k['status']]} · **Owner** {k['owner']}", "",
                k["definition"].strip(), "",
                "| | |", "|---|---|",
                f"| Formula | `{k['formula']}` |",
                f"| Grain | {k['grain']} |",
                f"| Source feeds | {', '.join(f'`{s}`' for s in k['source_feeds'])} |",
                f"| Tables | {', '.join(f'`{t}`' for t in k['gold_tables'])} |",
                f"| Queries | {', '.join(f'`sql/library/{q}.sql`' for q in k['queries'])} |", ""]
        if k["filters_exclusions"]:
            out += ["**Filters and exclusions**", ""] + [f"- {x}" for x in k["filters_exclusions"]] + [""]
        if k["limitations"]:
            out += ["**Known limitations**", ""] + [f"- {x}" for x in k["limitations"]] + [""]
    (ROOT / "docs").mkdir(exist_ok=True)
    (ROOT / "docs" / "KPI_CATALOGUE.md").write_text("\n".join(out).rstrip() + "\n")
    print(f"  docs/KPI_CATALOGUE.md written ({len(cat['kpis'])} KPIs, validated against library and pipeline)")
