"""
docs/guides/sqlserver-rust-blocks.mdx as written: the page's code blocks, taken from the
page, fill a table on Babelfish, load it in a Rust block, total it, write the totals by
the Rust client, and read them back in Python as Polars. The numbers the page quotes are
checked. The page's `dbo` schema and `default` profile are the test's schema and the test
project's `mssql` profile.
"""
import decimal
import re
from pathlib import Path

import polars as pl
import pytest

from integration_tests import rust_features
from integration_tests.mage_runner import execute_pipeline
from integration_tests.postgres.test_sql_block_matrix import build, error_of, output

PAGE = Path(__file__).resolve().parents[2] / 'docs' / 'guides' / 'sqlserver-rust-blocks.mdx'
PROFILE = dict(data_provider_profile='mssql')


def page():
    return PAGE.read_text()


def code_blocks(text):
    """The code blocks whose fence names a file: {name: code}."""
    return {name: code + '\n' for name, code in
            re.findall(r'```(?:rust|python) (\w+)\.(?:rs|py)\n(.*?)\n```', text, re.DOTALL)}


def fill_script(text):
    """The page's Python that fills the table."""
    return re.search(r"python - <<'PY'\n(.*?)\nPY\n", text, re.DOTALL).group(1)


@pytest.mark.timeout(1800)
def test_the_tutorial_runs_as_written(mage_project, mssql_settings, mssql_schema):
    schema, connection = mssql_schema
    text = page()
    blocks = {name: code.replace('dbo.', f'{schema}.') for name, code in
              code_blocks(text).items()}
    assert set(blocks) == {'load_orders', 'customer_totals', 'export_totals', 'check_totals'}
    # The page's server is the compose Babelfish; MAGE_TEST_MSSQL_* may name another.
    fill = (fill_script(text).replace('dbo.', f'{schema}.')
            .replace("port='1433'", f"port='{mssql_settings['port']}'")
            .replace("user='babelfish_user'", f"user='{mssql_settings['user']}'")
            .replace("password='12345678'", f"password='{mssql_settings['password']}'")
            .replace("database='master'", f"database='{mssql_settings['database']}'"))
    exec(compile(fill, 'fill', 'exec'), {})

    with rust_features.enabled(mage_project, 'mssql'):
        pipeline = build(mage_project, [
            dict(uuid='load_orders', type='data_loader', language='rust',
                 code=blocks['load_orders'], config=PROFILE),
            dict(uuid='customer_totals', type='transformer', language='rust',
                 code=blocks['customer_totals'], upstream=['load_orders']),
            dict(uuid='export_totals', type='data_exporter', language='rust',
                 code=blocks['export_totals'], upstream=['customer_totals'],
                 config=PROFILE),
        ])
        run = execute_pipeline(pipeline)
        assert run.status.value == 'completed', error_of(run)

    check = build(mage_project, [dict(
        uuid='check_totals', type='data_loader',
        code=blocks['check_totals'].replace("'io_config.yaml'), 'default')",
                                            "'io_config.yaml'), 'mssql')"),
    )])
    run = execute_pipeline(check)
    assert run.status.value == 'completed', error_of(run)
    totals = output(check, run, 'check_totals')
    if not isinstance(totals, pl.DataFrame):
        totals = pl.from_pandas(totals)
    assert totals.schema['orders'] == pl.Int32
    assert totals.schema['total'] == pl.Decimal(38, 2)
    assert str(totals.schema) in text
    assert totals.height == 50 and set(totals['orders']) == {20}
    total = sum(totals['total'].to_list())
    assert total == decimal.Decimal('625625.00')
    assert f'{total:,}' in text
    for row in totals.head(3).iter_rows():
        customer, orders, amount, last = row
        quoted = f'│ {customer:<8} ┆ {orders:<6} ┆ {amount:<13} ┆ {last:%Y-%m-%d %H:%M:%S} │'
        assert quoted in text, quoted
