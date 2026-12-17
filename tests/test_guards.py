"""Fast tests that need no Spark and no data: the safety rails."""
import pytest

from kestrel.ask import check_sql, SqlRejected
from kestrel import library, catalogue


@pytest.mark.parametrize("sql", [
    "select * from gold.fct_order where is_deleted = false",
    "WITH x AS (SELECT channel FROM gold.fct_sales_line) SELECT * FROM x",
    "select 'drop table x' as s from gold.dim_date",
    "select deleted_at_ist from gold.dim_outlet",
])
def test_guard_allows_read_only_gold(sql):
    assert check_sql(sql).startswith("SELECT * FROM (")


@pytest.mark.parametrize("sql", [
    "drop table gold.fct_order",
    "select * from silver.pos_sales_line",
    "select * from bronze . pos_transactions",
    "select * from gold.a; drop table gold.a",
    "select * from parquet.`/data/raw`",
    "select * from delta.`/tmp/x`",
    "with a as (select 1) delete from gold.x",
    "select reflect('java.lang.Runtime', 'getRuntime')",
    "update gold.x set a = 1",
])
def test_guard_blocks_everything_else(sql):
    with pytest.raises(SqlRejected):
        check_sql(sql)


def test_library_params_are_validated():
    q = library.get("sales/trace_figure_to_source_rows")
    assert "DATE'2026-06-15'" in q.render()
    with pytest.raises(ValueError):
        q.render({"business_date": "2026-06-15' OR 1=1 --"})
    with pytest.raises(ValueError):
        q.render({"channel": "MT' UNION SELECT 1"})
    with pytest.raises(ValueError):
        q.render({"nope": "1"})


def test_every_library_query_renders_with_defaults():
    for q in library.load_all():
        sql = q.render()
        assert "{{" not in sql, q.id


def test_catalogue_is_consistent_with_library_and_pipeline():
    assert catalogue.validate(catalogue.load()) == []
