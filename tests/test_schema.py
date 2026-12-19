"""Schema-drift rules: no Spark needed."""
from kestrel.contracts import POS_UOM_ALIASES, TEMP_UNIT_ALIASES, sql_alias_case
from kestrel.schema import (Profile, choose_target_type, judge_rename, lossless_cast_sql,
                            names_related, value_shape)


def test_target_type_prefers_contract_then_widening():
    assert choose_target_type({"int": 3, "string": 5}, "int")[0] == "int"
    assert choose_target_type({"smallint": 3, "bigint": 1}, None)[0] == "bigint"
    assert choose_target_type({"int": 3, "double": 1}, None)[0] == "double"
    assert choose_target_type({"int": 1, "string": 4}, None)[0] == "string"


def test_lossless_cast_rules():
    assert lossless_cast_sql("a", "int", "int") == ("`a`", "TRUE")
    assert lossless_cast_sql("a", "int", "string")[1] == "TRUE"
    v, ok = lossless_cast_sql("a", "string", "int")
    assert "DECIMAL(38,10)" in ok and "CASE WHEN" in v      # "12" ok, "12.5" / "N/A" not
    v, ok = lossless_cast_sql("a", "double", "int")
    assert "AS DOUBLE) = CAST(`a` AS DOUBLE)" in ok          # 12.0 ok, 12.5 not


def test_name_relations():
    assert names_related("quantity_units", "qty")[0]
    assert names_related("reading_ts", "readingTimestamp")[0]
    assert names_related("outlet_code", "Outlet_Code")[0]
    assert not names_related("unit_price", "cashier_id")[0]


def _num(lo, hi, med, n=100, typ="int"):
    return Profile(typ, n, lo, hi, med)


def test_rename_accepted_when_name_type_values_and_exclusivity_agree():
    v = judge_rename("quantity_units", "int", "qty", _num(1, 24, 2), _num(1, 20, 2), 0)
    assert v.accepted, v.reason


def test_rename_rejected_when_values_differ():
    v = judge_rename("quantity_units", "int", "qty", _num(1, 24, 2), _num(5000, 90000, 40000), 0)
    assert not v.accepted and "too different" in v.reason


def test_rename_rejected_when_both_columns_populated_together():
    v = judge_rename("quantity_units", "int", "qty", _num(1, 24, 2), _num(1, 20, 2), rows_both_populated=80)
    assert not v.accepted and "not a rename" in v.reason


def test_rename_rejected_when_names_unrelated():
    v = judge_rename("discount_amount", "double", "tax_amt", _num(0, 50, 5, typ="double"),
                     _num(0, 50, 5, typ="double"), 0)
    assert not v.accepted


def test_rename_of_absent_column_decided_on_name_and_type():
    v = judge_rename("quantity_units", "int", "qty", Profile("int", 0), _num(1, 20, 2), 0)
    assert v.accepted and "name and type only" in v.reason


def test_string_rename_uses_shared_values_or_shapes():
    x = Profile("string", 10, top_values=frozenset({"OUT-0001", "OUT-0002"}),
                shapes=frozenset({value_shape("OUT-0001")}))
    y = Profile("string", 10, top_values=frozenset({"OUT-0003"}), shapes=frozenset({value_shape("OUT-0003")}))
    assert judge_rename("outlet_code", "string", "outlet_cd", x, y, 0).accepted


def test_unit_alias_sql_normalises_spellings():
    sql = sql_alias_case("u", TEMP_UNIT_ALIASES)
    assert "'CS'" in sql and "THEN 'C'" in sql and "'KELVIN'" in sql and "UNRECOGNISED" in sql
    assert "'CASE'" in sql_alias_case("u", POS_UOM_ALIASES)
