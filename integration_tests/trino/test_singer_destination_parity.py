"""
The Trino Singer destination (`mage-service singer destination trino`, ADR-0050) against
what MageML's Python program left in Trino for the same lines (recorded in
singer_expected/trino_destination.json while it existed): in each catalog (memory, Iceberg,
Delta Lake), the table's columns and types, every row, and the saved state. Values of every
type, an append that adds a column, upserts by key, and enough rows to need several
statements.
"""
import datetime as dt
import decimal
import json
import subprocess
import sys
import uuid

import pytest

from integration_tests.postgres.test_integrations import singer_binary
from integration_tests.singer_expected import expected
from integration_tests.trino.test_integrations import (
    CONNECTORS,
    DESTINATION,
    RECORDS,
    SCHEMA,
)


def lines(records, schema=None, **schema_message):
    out = [dict(type='SCHEMA', stream='items', schema=schema or SCHEMA,
                key_properties=['id'], replication_method='FULL_TABLE', **schema_message)]
    out += [dict(type='RECORD', stream='items', record=r) for r in records]
    out.append(dict(type='STATE', value=dict(bookmarks=dict(items=dict(id=len(records))))))
    return out


def write(program, settings, catalog, schema, messages, tmp_path):
    folder = tmp_path / f'{program}_{uuid.uuid4().hex[:6]}'
    folder.mkdir()
    (folder / 'input.jsonl').write_text('\n'.join(json.dumps(m) for m in messages) + '\n')
    config = json.dumps(dict(
        catalog=catalog, connector=CONNECTORS[catalog], host=settings['host'],
        port=settings['port'], username=settings['user'], schema=schema, table='items'))
    command = ([sys.executable, str(DESTINATION)] if program == 'python'
               else [str(singer_binary()), 'singer', 'destination', 'trino'])
    result = subprocess.run(
        [*command, '--config_json', config, '--input_file_path', str(folder / 'input.jsonl'),
         '--state', str(folder / 'state.json')],
        capture_output=True, text=True, timeout=600)
    assert result.returncode == 0, result.stdout[-4000:] + result.stderr[-4000:]
    state = folder / 'state.json'
    return json.loads(state.read_text()) if state.exists() else None


def plain(value):
    """A value Trino's client gave, as JSON can hold it."""
    if isinstance(value, (dt.datetime, dt.date, dt.time)):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return f'decimal:{value}'
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, list):
        return [plain(v) for v in value]
    if isinstance(value, dict):
        return {k: plain(v) for k, v in value.items()}
    return value


# Each run's own time.
RUN_COLUMNS = ('_mage_created_at', '_mage_updated_at')


def table(tr, sort=True):
    columns = [[row[0], row[1]] for row in tr('DESCRIBE items')]
    names = [name for name, _ in columns]
    rows = [[f'<{names[i]}>' if names[i] in RUN_COLUMNS and v is not None else plain(v)
             for i, v in enumerate(row)] for row in tr('SELECT * FROM items ORDER BY id')]
    # Rows of one id (appended upserts) in an order of their own: by their values.
    if sort:
        rows.sort(key=lambda r: json.dumps(r, sort_keys=True, default=str))
    return dict(columns=columns, rows=rows)


@pytest.fixture
def fresh(trino_settings, trino_catalog):
    """A new schema of the catalog per program's run, dropped after the test."""
    import trino

    connection = trino.dbapi.connect(**trino_settings)
    made = []

    def make():
        name = f'it_{uuid.uuid4().hex[:12]}'
        cursor = connection.cursor()
        cursor.execute(f'CREATE SCHEMA {trino_catalog}.{name}')
        cursor.fetchall()
        made.append(name)
        client = trino.dbapi.connect(catalog=trino_catalog, schema=name, **trino_settings)

        def tr(statement):
            cursor = client.cursor()
            cursor.execute(statement)
            return cursor.fetchall()

        return name, tr

    yield make
    for name in made:
        cursor = connection.cursor()
        cursor.execute(f'DROP SCHEMA IF EXISTS {trino_catalog}.{name} CASCADE')
        cursor.fetchall()
    connection.close()


def check(key, compute):
    want = expected('trino_destination', key, lambda: compute('python'))
    assert compute('rust') == want


def test_values(trino_settings, trino_catalog, fresh, tmp_path):
    def compute(program):
        schema, tr = fresh()
        state = write(program, trino_settings, trino_catalog, schema, lines(RECORDS), tmp_path)
        return dict(table(tr), state=state)

    check(f'values_{trino_catalog}', compute)


def test_an_append_with_a_new_column(trino_settings, trino_catalog, fresh, tmp_path):
    def compute(program):
        schema, tr = fresh()
        write(program, trino_settings, trino_catalog, schema, lines(RECORDS[:1]), tmp_path)
        wider = json.loads(json.dumps(SCHEMA))
        # One new column: with two, the Python program's ALTER TABLE failed (I-745,
        # test_singer_destination.py).
        wider['properties']['extra'] = {'type': ['null', 'string']}
        write(program, trino_settings, trino_catalog, schema,
              lines([dict(RECORDS[1], extra="it's new")], wider), tmp_path)
        return table(tr)

    check(f'append_{trino_catalog}', compute)


def test_upserts(trino_settings, trino_catalog, fresh, tmp_path):
    upsert = dict(unique_constraints=['id'], unique_conflict_method='UPDATE')

    def compute(program):
        schema, tr = fresh()
        write(program, trino_settings, trino_catalog, schema, lines(RECORDS, **upsert),
              tmp_path)
        changed = [dict(RECORDS[0], name="changed 'here'"), dict(RECORDS[2], id=4),
                   dict(RECORDS[1], price=2.5), dict(RECORDS[1], price=3.5)]
        write(program, trino_settings, trino_catalog, schema, lines(changed, **upsert),
              tmp_path)
        ignored = dict(unique_constraints=['id'], unique_conflict_method='IGNORE')
        write(program, trino_settings, trino_catalog, schema,
              lines([dict(RECORDS[0], name='ignored')], **ignored), tmp_path)
        return table(tr)

    check(f'upserts_{trino_catalog}', compute)


def test_many_rows(trino_settings, trino_catalog, fresh, tmp_path):
    """Rows past query_max_length: several INSERT statements."""
    records = [dict(id=i, big=i * 3, price=i / 7, flag=i % 2 == 0, name=f"row {i} it's",
                    created='2024-01-01T00:00:00+00:00', payload={'i': i}, tags=[str(i)],
                    counts=[i]) for i in range(3000)]

    def compute(program):
        schema, tr = fresh()
        write(program, trino_settings, trino_catalog, schema, lines(records), tmp_path)
        rows = table(tr, sort=False)['rows']
        return dict(count=len(rows), first=rows[:2], last=rows[-2:])

    check(f'many_{trino_catalog}', compute)
