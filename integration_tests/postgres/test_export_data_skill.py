"""
The mageml-export-data skill's Python examples, as written, against PostgreSQL: a rerun of
a day replaces the day, an upsert updates and adds by key, and files are written.
"""
import os
import re
import textwrap
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import yaml

SKILL = Path(__file__).resolve().parents[2] / '.agents' / 'skills' / 'mageml-export-data'


def python_blocks():
    text = (SKILL / 'SKILL.md').read_text()
    return [textwrap.dedent(body) for _, body in
            re.findall(r'^( *)```python\n(.*?)^\1```', text, re.S | re.M)]


def project(tmp_path, postgres_settings, schema):
    profile = dict(
        POSTGRES_DBNAME=postgres_settings['dbname'],
        POSTGRES_HOST=postgres_settings['host'],
        POSTGRES_PORT=int(postgres_settings['port']),
        POSTGRES_USER=postgres_settings['user'],
        POSTGRES_PASSWORD=postgres_settings['password'],
        POSTGRES_SCHEMA=schema,
    )
    (tmp_path / 'io_config.yaml').write_text(yaml.safe_dump({'default': profile}))
    return str(tmp_path)


def rows(pg, sql):
    with pg.cursor() as cursor:
        cursor.execute(sql)
        return cursor.fetchall()


def test_a_rerun_of_a_day_replaces_it(tmp_path, pg, postgres_settings, schema):
    code = python_blocks()[0].replace("'analytics'", f"'{schema}'") \
        .replace('analytics.orders', f'{schema}.orders')
    namespace = {'data_exporter': lambda function: function}
    with patch('mage_ai.settings.repo.get_repo_path',
               return_value=project(tmp_path, postgres_settings, schema)):
        exec(code, namespace)
        for day, amount in [('2026-01-30', 1.0), ('2026-01-31', 1.0), ('2026-01-31', 2.0)]:
            orders = pd.DataFrame({'day': [day] * 2, 'id': [1, 2], 'amount': [amount] * 2})
            namespace['export_orders'](orders, day=day)

    totals = rows(pg, f'SELECT day, sum(amount), count(*) FROM {schema}.orders '
                      'GROUP BY day ORDER BY day')
    assert totals == [('2026-01-30', 2.0, 2), ('2026-01-31', 4.0, 2)], \
        'the rerun of 2026-01-31 must replace its rows'


def test_an_upsert_updates_and_adds_by_key(pg, postgres_settings, schema):
    from mage_ai.io.postgres import Postgres

    code = python_blocks()[1].replace("'analytics'", f"'{schema}'")
    with Postgres(verbose=False, **postgres_settings) as postgres:
        for customers in (pd.DataFrame({'customer_id': [1, 2], 'tier': ['a', 'b']}),
                          pd.DataFrame({'customer_id': [2, 3], 'tier': ['c', 'd']})):
            exec(code, {'postgres': postgres, 'customers': customers})

    assert rows(pg, f'SELECT customer_id, tier FROM {schema}.customers ORDER BY 1') == \
        [(1, 'a'), (2, 'c'), (3, 'd')], 'customer 2 must be updated and 3 added'


def test_the_file_examples_write_their_files(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    os.makedirs('output')
    df = pd.DataFrame({'id': [1, 2]})

    exec(python_blocks()[2], {'df': df})

    assert pd.read_parquet('output/orders.parquet')['id'].tolist() == [1, 2]
    assert pd.read_csv('output/orders.csv.gz')['id'].tolist() == [1, 2], \
        'the .gz file must be a gzip CSV'
