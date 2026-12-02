"""
A SQL block's temporal join in the editor (streaming/sql/joins.py Histories): the same versions as
the engine's lookup (connector-postgres lookup.rs), read with its queries through the
block's io_config.yaml profile, from the history the PostgreSQL sink writes.
"""
from types import SimpleNamespace

import pytest

from mage_ai.streaming import sql
from mage_ai.streaming.sample_runner import _run_sql
from mage_ai.streaming.sinks.postgres import PostgresSink

QUERY = """
SELECT o.order_id, p.price, p.title AS product
FROM {{ df_1 }} AS o
LEFT JOIN products_history FOR SYSTEM_TIME AS OF o.ordered_at AS p ON o.product_id = p.id
ORDER BY o.order_id
"""


def change(id_, title, price, op, at):
    return dict(id=id_, title=title, price=price, _mage_operation=op, _mage_commit_time=at)


@pytest.fixture
def project(tmp_path, postgres_settings, schema):
    """A project whose default profile reaches the test's schema, with a history written
    by the PostgreSQL sink and a plain table."""
    (tmp_path / 'io_config.yaml').write_text(
        'default:\n'
        f"  POSTGRES_HOST: {postgres_settings['host']}\n"
        f"  POSTGRES_PORT: {postgres_settings['port']}\n"
        f"  POSTGRES_DBNAME: {postgres_settings['dbname']}\n"
        f"  POSTGRES_USER: {postgres_settings['user']}\n"
        f"  POSTGRES_PASSWORD: {postgres_settings['password']}\n"
        f'  POSTGRES_SCHEMA: {schema}\n'
    )
    sink = PostgresSink(dict(
        connector_type='postgres',
        host=postgres_settings['host'],
        port=postgres_settings['port'],
        database=postgres_settings['dbname'],
        username=postgres_settings['user'],
        password=postgres_settings['password'],
        schema=schema,
        table='products_history',
        history=dict(key='id'),
    ))
    try:
        sink.batch_write([
            change(7, 'tea', 4, 'insert', '2026-11-01T00:00:00Z'),
            change(8, 'cake', 3, 'insert', '2026-11-01T00:00:00Z'),
            change(7, 'tea', 5, 'update', '2026-11-03T00:00:00Z'),
            change(8, 'cake', 3, 'delete', '2026-11-04T00:00:00Z'),
        ])
    finally:
        sink.destroy()
    return str(tmp_path)


def test_each_message_joins_the_version_valid_at_its_time(project, pg, schema):
    messages = [
        dict(order_id=1, product_id=7, ordered_at='2026-11-02T00:00:00Z'),
        # Unix milliseconds, 2026-11-03T12:00:00Z: the second version.
        dict(order_id=2, product_id=7, ordered_at=1793707200000),
        dict(order_id=3, product_id=8, ordered_at='2026-11-02T00:00:00Z'),
        # Deleted by then; no key; no time.
        dict(order_id=4, product_id=8, ordered_at='2026-11-05T00:00:00Z'),
        dict(order_id=5, ordered_at='2026-11-02T00:00:00Z'),
        dict(order_id=6, product_id=7),
    ]
    with sql.Histories(project, {}) as histories:
        rows = sql.run(QUERY, messages, histories=histories)
    assert rows == [
        dict(order_id=1, price=4.0, product='tea'),
        dict(order_id=2, price=5.0, product='tea'),
        dict(order_id=3, price=3.0, product='cake'),
        dict(order_id=4, price=None, product=None),
        dict(order_id=5, price=None, product=None),
        dict(order_id=6, price=None, product=None),
    ]


def test_proctime_reads_current_versions_and_a_plain_tables_rows(project, pg, schema):
    with pg.cursor() as cursor:
        cursor.execute(f'CREATE TABLE {schema}.shops (id text, city text)')
        cursor.execute(f"INSERT INTO {schema}.shops VALUES ('s1', 'Cartago')")
    pg.commit()
    query = (
        'SELECT o.order_id, p.price, s.city FROM {{ df_1 }} AS o '
        'LEFT JOIN products_history FOR SYSTEM_TIME AS OF PROCTIME() AS p '
        '  ON o.product_id = p.id '
        f'LEFT JOIN {schema}.shops FOR SYSTEM_TIME AS OF PROCTIME() AS s ON o.shop = s.id '
        'ORDER BY o.order_id'
    )
    messages = [dict(order_id=1, product_id=7, shop='s1'), dict(order_id=2, product_id=8)]
    with sql.Histories(project, {}) as histories:
        rows = sql.run(query, messages, histories=histories)
    assert rows == [dict(order_id=1, price=5.0, city='Cartago'),
                    dict(order_id=2, price=None, city=None)]

    with pytest.raises(sql.StreamSqlError, match='not a history table'):
        with sql.Histories(project, {}) as histories:
            sql.run(query.replace('PROCTIME() AS s', 'o.at AS s'),
                    [dict(order_id=1, shop='s1', at='2026-11-02T00:00:00Z')],
                    histories=histories)


def test_a_wait_ends_at_its_limit_when_the_history_is_behind(project):
    logged = []
    messages = [dict(order_id=1, product_id=7, ordered_at='2030-01-01T00:00:00Z')]
    with sql.Histories(project, {}, wait_seconds=0.3, log=logged.append) as histories:
        rows = sql.run(QUERY, messages, histories=histories)
    assert rows == [dict(order_id=1, price=5.0, product='tea')]
    assert len(logged) == 1 and 'not through this batch' in logged[0], logged


def test_the_sample_run_reads_the_blocks_profile(project, schema):
    block = SimpleNamespace(uuid='enrich', content=QUERY, configuration={})
    part = _run_sql(project, [block], [dict(order_id=1, product_id=7,
                                            ordered_at='2026-11-02T00:00:00Z')], {})
    assert part['outputs'] == {'enrich': [dict(order_id=1, price=4.0, product='tea')]}

    # A column the history has not: the error lists the ones it has.
    block.content = QUERY.replace('p.title', 'p.name')
    part = _run_sql(project, [block], [dict(order_id=1, product_id=7)], {})
    assert 'products_history has the columns id, title, price' in part['error']['message']

    block.configuration = dict(data_provider_profile='missing')
    part = _run_sql(project, [block], [dict(order_id=1, product_id=7)], {})
    assert "Profile 'missing'" in part['error']['message']
