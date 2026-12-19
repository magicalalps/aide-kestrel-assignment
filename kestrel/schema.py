"""Schema drift decisions: type conflicts and renamed columns.

Everything here is pure (no Spark), so the rules are unit-tested. bronze.py and
staging.py gather the facts (types, value profiles) and act on the verdicts.

Type conflicts. Files of one feed may carry the same column with different
types (int in one file, string in another). We pick one target type per column
(the contract type, else a safe widening, else the most common type) and cast
each value only if the cast keeps the same information: "12" -> 12 is fine,
"12.5" -> 12 or "N/A" -> NULL is not. Values that would change keep their
original text in `_rescued_data` and the typed column is NULL for that row.

Renames. A column the contract does not know, arriving in files where a
contract column is missing, may be that column under a new name (`qty` for
`quantity_units`). It is mapped only when all of these hold:
  1. the names are related (same words after synonyms, or nearly the same spelling),
  2. the types belong to the same family,
  3. the values look alike (overlapping ranges and medians, or shared values/shapes),
  4. the two columns are never both populated on the same row.
Otherwise the column is rejected: it stays in bronze, silver does not use it.
Both outcomes are reported with the evidence.
"""
from __future__ import annotations

import difflib
import re
from dataclasses import dataclass

from .contracts import NAME_SYNONYMS

INTEGRAL = ("tinyint", "smallint", "int", "bigint")
FRACTIONAL = ("float", "double")


def family(t: str) -> str:
    t = t.lower()
    if t in INTEGRAL:
        return "integral"
    if t in FRACTIONAL or t.startswith("decimal"):
        return "fractional"
    if t == "string":
        return "string"
    if t == "boolean":
        return "boolean"
    if t in ("date", "timestamp", "timestamp_ntz"):
        return "temporal"
    return "other"


def is_numeric(t: str) -> bool:
    return family(t) in ("integral", "fractional")


def choose_target_type(types_by_files: dict[str, int], contract_type: str | None,
                       existing_type: str | None = None) -> tuple[str, str]:
    """Pick one type for a column seen with several. Returns (type, why)."""
    if contract_type:
        return contract_type, "contract type"
    if existing_type:
        return existing_type, "type already in bronze"
    types = list(types_by_files)
    if len(types) == 1:
        return types[0], "only type seen"
    if all(family(t) == "integral" for t in types):
        return max(types, key=INTEGRAL.index), "widest integer type (lossless widening)"
    if all(is_numeric(t) for t in types):
        return "double", "integer and fractional mixed: double"
    best = max(types, key=lambda t: (types_by_files[t], t == "string"))
    return best, f"most common type ({types_by_files[best]} files)"


def lossless_cast_sql(col: str, src: str, tgt: str) -> tuple[str, str]:
    """(value_expr, lossless_predicate) to cast `col` from src to tgt.

    value_expr is NULL where the cast would change the information;
    lossless_predicate is true where it does not (NULL input counts as lossless).
    Works with ANSI mode off, where a failed CAST yields NULL instead of failing."""
    c = f"`{col}`"
    src, tgt = src.lower(), tgt.lower()
    if src == tgt:
        return c, "TRUE"
    fs, ft = family(src), family(tgt)
    if ft == "string":
        return f"CAST({c} AS STRING)", "TRUE"
    if fs == "string":
        v = f"nullif(trim({c}), '')"
        if ft in ("integral", "fractional"):
            exact = f"CAST({v} AS DECIMAL(38,10))"
            ok = f"({v} IS NULL OR ({exact} IS NOT NULL AND CAST(CAST({v} AS {tgt}) AS DECIMAL(38,10)) = {exact}))"
        else:
            ok = f"({v} IS NULL OR CAST({v} AS {tgt}) IS NOT NULL)"
        return f"CASE WHEN {ok} THEN CAST({v} AS {tgt}) END", ok
    if fs in ("integral", "fractional", "boolean") and ft in ("integral", "fractional"):
        ok = f"({c} IS NULL OR CAST(CAST({c} AS {tgt}) AS DOUBLE) = CAST({c} AS DOUBLE))"
        return f"CASE WHEN {ok} THEN CAST({c} AS {tgt}) END", ok
    if ft == "boolean" and fs in ("integral", "fractional"):
        ok = f"({c} IS NULL OR {c} IN (0, 1))"
        return f"CASE WHEN {ok} THEN CAST({c} AS BOOLEAN) END", ok
    ok = f"({c} IS NULL OR CAST(CAST({c} AS {tgt}) AS STRING) = CAST({c} AS STRING))"
    return f"CASE WHEN {ok} THEN CAST({c} AS {tgt}) END", ok


# ----------------------------------------------------------------------------- renames

def name_tokens(name: str) -> list[str]:
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name)
    toks = [t for t in re.split(r"[^A-Za-z0-9]+", s.lower()) if t]
    return [NAME_SYNONYMS.get(t, t) for t in toks]


def names_related(a: str, b: str) -> tuple[bool, str]:
    if a.lower() == b.lower():
        return True, "same name, different case"
    ta, tb = set(name_tokens(a)), set(name_tokens(b))
    if ta and tb and (ta <= tb or tb <= ta):
        return True, f"same words after synonyms ({'/'.join(sorted(ta))} ~ {'/'.join(sorted(tb))})"
    ratio = difflib.SequenceMatcher(None, "".join(name_tokens(a)), "".join(name_tokens(b))).ratio()
    if ratio >= 0.8:
        return True, f"similar spelling ({ratio:.2f})"
    return False, f"names unrelated (spelling similarity {ratio:.2f})"


@dataclass
class Profile:
    """Summary of one column's non-null values (from a sample is fine)."""
    type: str
    nonnull: int
    min: float | None = None
    max: float | None = None
    median: float | None = None
    top_values: frozenset = frozenset()
    shapes: frozenset = frozenset()


def value_shape(v: str) -> str:
    return re.sub(r"(A)+", "A", re.sub(r"(9)+", "9", re.sub(r"[A-Za-z]", "A", re.sub(r"\d", "9", v))))


def values_alike(x: Profile, y: Profile) -> tuple[bool, str]:
    if x.nonnull == 0 or y.nonnull == 0:
        return False, "one side has no values to compare"
    if is_numeric(x.type) and is_numeric(y.type):
        if None in (x.min, x.max, y.min, y.max, x.median, y.median):
            return False, "numeric profile incomplete"
        lo, hi = max(x.min, y.min), min(x.max, y.max)
        span = max(x.max, y.max) - min(x.min, y.min)
        overlap = 1.0 if span == 0 else max(0.0, hi - lo) / span
        mx, my = abs(x.median), abs(y.median)
        if max(mx, my) <= 1:
            med_ok = abs(x.median - y.median) <= 1
        else:
            med_ok = min(mx, my) > 0 and max(mx, my) / min(mx, my) <= 3 and (x.median >= 0) == (y.median >= 0)
        ok = overlap >= 0.3 and med_ok
        return ok, (f"ranges overlap {overlap:.0%}, medians {x.median:g} vs {y.median:g}"
                    + ("" if ok else " (too different)"))
    if family(x.type) == family(y.type) == "string":
        inter = len(x.top_values & y.top_values)
        union = len(x.top_values | y.top_values) or 1
        jac = inter / union
        sj = len(x.shapes & y.shapes) / (len(x.shapes | y.shapes) or 1)
        ok = jac >= 0.2 or sj >= 0.5
        return ok, f"shared values {jac:.0%}, shared value shapes {sj:.0%}" + ("" if ok else " (too different)")
    return False, f"type families differ ({family(x.type)} vs {family(y.type)})"


@dataclass
class RenameVerdict:
    accepted: bool
    reason: str


def judge_rename(contract_col: str, contract_type: str, variant_col: str,
                 contract_profile: Profile, variant_profile: Profile,
                 rows_both_populated: int, declared: bool = False) -> RenameVerdict:
    if declared:
        return RenameVerdict(True, "declared alias in contracts.DECLARED_ALIASES")
    name_ok, name_why = names_related(contract_col, variant_col)
    fam_ok = (family(contract_type) == family(variant_profile.type)
              or (is_numeric(contract_type) and is_numeric(variant_profile.type)))
    both_share = rows_both_populated / max(variant_profile.nonnull, 1)
    exclusive = both_share <= 0.01
    if contract_profile.nonnull == 0:
        # The contract column never arrived, so there are no values to compare
        # with. Name and type are all the evidence there is; say so.
        evidence = (f"name: {name_why}; type: {variant_profile.type} vs contract {contract_type}"
                    f"{'' if fam_ok else ' (different family)'}; values: contract column absent "
                    f"everywhere, nothing to compare (decided on name and type only)")
        return RenameVerdict(name_ok and fam_ok, evidence)
    val_ok, val_why = values_alike(contract_profile, variant_profile)
    evidence = (f"name: {name_why}; type: {variant_profile.type} vs contract {contract_type}"
                f"{'' if fam_ok else ' (different family)'}; values: {val_why}; "
                f"both populated on {both_share:.1%} of rows{'' if exclusive else ' (not a rename)'}")
    return RenameVerdict(name_ok and fam_ok and exclusive and val_ok, evidence)
