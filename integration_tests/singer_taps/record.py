"""
Records what real singer-io taps write (tap-postgres 0.2.1, tap-mysql 1.17.7, tap-mongodb
3.3.0) for the source data below, into this folder, for the compatibility tests of the
engine's destinations (SINGER_GAPS F1), and what a singer-sdk tap writes in batch mode
(MeltanoLabs' tap-postgres 0.10.0 on singer-sdk 0.54.9, SINGER_GAPS A6). CI replays the
recordings; the taps are not installed there.

The taps need Python 3.10 and their own environments, outside MageML's:

    for tap in tap-postgres tap-mysql tap-mongodb; do
      uv venv -p 3.10 $TAPS/$tap
    done
    # tap-postgres pins psycopg2 2.7.4, which no longer builds: psycopg2-binary is the same
    uv pip install -p $TAPS/tap-postgres/bin/python --no-deps tap-postgres==0.2.1
    uv pip install -p $TAPS/tap-postgres/bin/python singer-python==5.3.1 \\
      "psycopg2-binary<2.10" strict-rfc3339==0.7
    uv pip install -p $TAPS/tap-mysql/bin/python tap-mysql==1.17.7 "cryptography<45"
    uv pip install -p $TAPS/tap-mongodb/bin/python tap-mongodb==3.3.0
    uv venv -p 3.12 $TAPS/sdk-tap-postgres
    uv pip install -p $TAPS/sdk-tap-postgres/bin/python meltanolabs-tap-postgres==0.10.0

Then, with the compose PostgreSQL, MySQL and MongoDB up and integration_tests' MAGE_TEST_*
settings in the environment:

    TZ=UTC TAPS=$TAPS uv run --no-sync python -m integration_tests.singer_taps.record

Each tap writes its messages as it does for users: versions, ACTIVATE_VERSION,
time_extracted, Decimal digits, its own date-time forms, and (tap-mongodb) bare NaN and
empty schemas. TZ=UTC: tap-mongodb reads naive date-times in the machine's zone.
"""
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent

POSTGRES = """
DROP SCHEMA IF EXISTS tap_src CASCADE;
CREATE SCHEMA tap_src;
CREATE TABLE tap_src.customers (
  id integer PRIMARY KEY, big bigint, small smallint, amount numeric(18,4), ratio real,
  score double precision, active boolean, name text, code varchar(20), country char(3),
  born date, wake time, seen timestamp, updated_at timestamptz, profile jsonb, extra json,
  ext_id uuid, tags text[], counts integer[]);
INSERT INTO tap_src.customers VALUES
 (1, 9223372036854775807, -32768, 12345678901234.5678, 3.25, 1.0e300, true, 'Ana', 'A-1',
  'CRI', '1990-01-31', '23:59:59.999999', '2024-02-29 12:34:56.789',
  '2024-02-29 12:34:56.789+00', '{"tier": "gold", "n": [1, 2]}', '{"a": null}',
  'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', ARRAY['x','y,z','é'], ARRAY[1,2,3]),
 (2, NULL, NULL, -0.0001, NULL, NULL, false, 'Zoë "quoted"', NULL, 'USA', '0001-01-01',
  '00:00:00', '1970-01-01 00:00:00', '2000-01-01 00:00:00-06', '[]', 'null', NULL,
  ARRAY[]::text[], NULL),
 (3, 1, 0, 0, 'NaN', '-Infinity', NULL, '日本語 text', '', NULL, '9999-12-31', '12:00:00',
  '2262-04-11 23:47:16.854775', '2026-12-05 21:00:00+05:30', '{"nested": {"deep": true}}',
  '{"k": "v"}', 'ffffffff-ffff-ffff-ffff-ffffffffffff', ARRAY[NULL,'n'], ARRAY[NULL,0]);
CREATE TABLE tap_src.orders (
  order_id bigint PRIMARY KEY, customer_id integer, total numeric(10,2),
  placed_at timestamptz NOT NULL, note text);
INSERT INTO tap_src.orders SELECT g, (g % 3) + 1, g * 1.25,
  timestamptz '2026-01-01 00:00:00+00' + g * interval '1 hour',
  CASE WHEN g % 5 = 0 THEN NULL ELSE 'order ' || g END FROM generate_series(1, 250) g;
"""

# Between the two runs: a row deleted, a row changed, rows added past the bookmark.
POSTGRES_CHANGES = """
DELETE FROM tap_src.customers WHERE id = 2;
UPDATE tap_src.customers SET name = 'Ana María' WHERE id = 1;
INSERT INTO tap_src.orders SELECT g, 1, g * 0.5,
  timestamptz '2026-01-11 10:00:00+00' + (g - 250) * interval '1 minute', 'late ' || g
  FROM generate_series(251, 260) g;
"""

MYSQL = [
    "SET time_zone = '+00:00'",
    'DROP DATABASE IF EXISTS tap_src',
    'CREATE DATABASE tap_src',
    """CREATE TABLE tap_src.items (
      id INT PRIMARY KEY, big BIGINT, tiny TINYINT, flag TINYINT(1), bits BIT(1),
      price DECIMAL(20,6), ratio FLOAT, score DOUBLE, name VARCHAR(50), body TEXT, code CHAR(3),
      born DATE, wake TIME, seen DATETIME(6), stamp TIMESTAMP(3) NULL, yr YEAR, doc JSON,
      raw VARBINARY(8), kind ENUM('a','b'), updated_at DATETIME NOT NULL)
      CHARACTER SET utf8mb4""",
    # tap-mysql fails on DATETIME 9999-12-31 23:59:59.999999 (year 10000 once it adds its
    # zone): a day earlier.
    """INSERT INTO tap_src.items VALUES
      (1, 9223372036854775807, -128, 1, b'1', 99999999999999.999999, 1.5, 1e300, 'Ana',
       'line\\nbreak', 'CRI', '1990-01-31', '838:59:59', '2024-02-29 12:34:56.789012',
       '2024-02-29 12:34:56.789', 2024, '{"tier": "gold", "n": [1, 2]}', x'00ff10', 'a',
       '2026-01-01 00:00:00'),
      (2, NULL, NULL, 0, b'0', -0.000001, NULL, NULL, 'Zoë "quoted"', NULL, NULL,
       '1000-01-01', '-12:30:00', '1000-01-01 00:00:00', NULL, NULL, 'null', NULL, NULL,
       '2026-01-02 00:00:00'),
      (3, 1, 0, NULL, NULL, 0, 0, -1.5, '日本語', '', '', '9999-12-31', '00:00:00',
       '9999-12-30 23:59:59.999999', '2038-01-19 03:14:07.000', 1901,
       '{"nested": {"deep": true}}', x'', 'b', '2026-01-03 00:00:00')""",
]


def setting(name, default=None):
    return os.getenv(f'MAGE_TEST_{name}', default)


def run_tap(executable, arguments, output=None):
    result = subprocess.run([str(executable), *arguments], capture_output=True, text=True,
                            timeout=600)
    if result.returncode != 0:
        raise RuntimeError(f'{executable} {arguments}: {result.stderr[-3000:]}')
    if output is not None:
        output.write_text(result.stdout)
    return result.stdout


def select(catalog, streams, metadata):
    """The catalog's chosen streams, every field selected, with their stream metadata."""
    kept = [s for s in catalog['streams'] if s['tap_stream_id'] in streams]
    for stream in kept:
        for entry in stream['metadata']:
            entry['metadata']['selected'] = True
            if entry['breadcrumb'] == []:
                entry['metadata'].update(metadata[stream['tap_stream_id']])
    return dict(streams=kept)


def last_state(lines):
    states = [json.loads(line) for line in lines.splitlines() if '"STATE"' in line]
    return states[-1]['value']


def record_postgres(taps, work):
    import psycopg2

    connection = psycopg2.connect(
        host=setting('POSTGRES_HOST', '127.0.0.1'), port=int(setting('POSTGRES_PORT', 15432)),
        user=setting('POSTGRES_USER', 'postgres'), password=setting('POSTGRES_PASSWORD'),
        dbname=setting('POSTGRES_DBNAME', 'test'))
    connection.autocommit = True
    connection.cursor().execute(POSTGRES)
    tap = taps / 'tap-postgres' / 'bin' / 'tap-postgres'
    config = work / 'postgres.json'
    config.write_text(json.dumps(dict(
        host=setting('POSTGRES_HOST', '127.0.0.1'), port=int(setting('POSTGRES_PORT', 15432)),
        user=setting('POSTGRES_USER', 'postgres'), password=setting('POSTGRES_PASSWORD'),
        dbname=setting('POSTGRES_DBNAME', 'test'), filter_dbs=setting('POSTGRES_DBNAME', 'test'),
    )))
    catalog = json.loads(run_tap(tap, ['--config', config, '--discover']))
    database = setting('POSTGRES_DBNAME', 'test')
    chosen = select(catalog, {f'{database}-tap_src-customers', f'{database}-tap_src-orders'}, {
        f'{database}-tap_src-customers': {'replication-method': 'FULL_TABLE'},
        f'{database}-tap_src-orders': {'replication-method': 'INCREMENTAL',
                                       'replication-key': 'placed_at'},
    })
    properties = work / 'postgres_catalog.json'
    properties.write_text(json.dumps(chosen))
    first = run_tap(tap, ['--config', config, '--properties', properties],
                    HERE / 'tap_postgres_first.jsonl')
    state = work / 'postgres_state.json'
    state.write_text(json.dumps(last_state(first)))
    connection.cursor().execute(POSTGRES_CHANGES)
    run_tap(tap, ['--config', config, '--properties', properties, '--state', state],
            HERE / 'tap_postgres_second.jsonl')


def record_mysql(taps, work):
    python = taps / 'tap-mysql' / 'bin' / 'python'
    statements = json.dumps(MYSQL)
    subprocess.run([str(python), '-c', (
        'import json, sys, pymysql\n'
        'c = pymysql.connect(host=sys.argv[1], port=int(sys.argv[2]), user=sys.argv[3], '
        'password=sys.argv[4], autocommit=True)\n'
        'cursor = c.cursor()\n'
        'for s in json.loads(sys.argv[5]): cursor.execute(s)\n'
    ), setting('MYSQL_HOST', '127.0.0.1'), setting('MYSQL_PORT', '13306'),
        setting('MYSQL_USER', 'root'), setting('MYSQL_PASSWORD'), statements], check=True)
    tap = taps / 'tap-mysql' / 'bin' / 'tap-mysql'
    config = work / 'mysql.json'
    config.write_text(json.dumps(dict(
        host=setting('MYSQL_HOST', '127.0.0.1'), port=int(setting('MYSQL_PORT', 13306)),
        user=setting('MYSQL_USER', 'root'), password=setting('MYSQL_PASSWORD'),
        filter_dbs='tap_src',
    )))
    catalog = json.loads(run_tap(tap, ['--config', config, '--discover']))
    chosen = select(catalog, {'tap_src-items'}, {
        'tap_src-items': {'replication-method': 'INCREMENTAL', 'replication-key': 'updated_at'},
    })
    properties = work / 'mysql_catalog.json'
    properties.write_text(json.dumps(chosen))
    run_tap(tap, ['--config', config, '--properties', properties], HERE / 'tap_mysql.jsonl')


def record_mongodb(taps, work):
    python = taps / 'tap-mongodb' / 'bin' / 'python'
    port = setting('MONGODB_PORT', '17017')
    # A user with readAnyDatabase: the tap lists databases through its user's roles.
    subprocess.run([str(python), '-c', (
        'import datetime, sys, pymongo\n'
        'from bson import Decimal128, Int64, ObjectId\n'
        'c = pymongo.MongoClient(f"mongodb://127.0.0.1:{sys.argv[1]}/?directConnection=true")\n'
        'try:\n'
        '    c.admin.command("dropUser", "tapreader")\n'
        'except Exception:\n'
        '    pass\n'
        'c.admin.command("createUser", "tapreader", pwd="tapreader", '
        'roles=[{"role": "readAnyDatabase", "db": "admin"}])\n'
        'db = c["tap_src"]\n'
        'db.drop_collection("events")\n'
        'db.events.insert_many([\n'
        ' {"_id": ObjectId("65f000000000000000000001"), "name": "Ana", "n": 1, '
        '"big": Int64(9223372036854775807), "price": Decimal128("12345678901234.5678"), '
        '"score": 1.5, "active": True, "at": datetime.datetime(2024, 2, 29, 12, 34, 56, 789000), '
        '"tags": ["x", "y"], "doc": {"tier": "gold", "n": [1, 2]}, '
        '"updated": datetime.datetime(2026, 1, 1)},\n'
        ' {"_id": ObjectId("65f000000000000000000002"), "name": "Zo\\u00eb \\"quoted\\"", '
        '"n": None, "price": Decimal128("-0.0001"), "score": float("nan"), "active": False, '
        '"at": None, "tags": [], "doc": {}, "updated": datetime.datetime(2026, 1, 2)},\n'
        ' {"_id": ObjectId("65f000000000000000000003"), "name": "\\u65e5\\u672c\\u8a9e", '
        '"n": -5, "mixed": "text", "score": -1e300, "tags": [None, 1, "two"], '
        '"doc": {"nested": {"deep": True}}, "updated": datetime.datetime(2026, 1, 3)},\n'
        '])\n'
    ), port], check=True)
    tap = taps / 'tap-mongodb' / 'bin' / 'tap-mongodb'
    config = work / 'mongodb.json'
    config.write_text(json.dumps(dict(host='127.0.0.1', port=port, user='tapreader',
                                      password='tapreader', database='admin',
                                      replica_set='rs0')))
    catalog = json.loads(run_tap(tap, ['--config', config, '--discover']))
    chosen = select(catalog, {'tap_src-events'}, {
        'tap_src-events': {'replication-method': 'INCREMENTAL', 'replication-key': 'updated'},
    })
    properties = work / 'mongodb_catalog.json'
    properties.write_text(json.dumps(chosen))
    run_tap(tap, ['--config', config, '--catalog', properties], HERE / 'tap_mongodb.jsonl')


def record_sdk_postgres(taps, work):
    """MeltanoLabs' tap-postgres (singer-sdk) in batch mode: BATCH messages naming gzip JSON
    lines files (SINGER_GAPS A6). The files are kept under sdk_batches/ with stable names and
    the manifests name them as file://{BATCHES}/<name>, which the tests fill in."""
    import gzip
    import shutil

    import psycopg2

    connection = psycopg2.connect(
        host=setting('POSTGRES_HOST', '127.0.0.1'), port=int(setting('POSTGRES_PORT', 15432)),
        user=setting('POSTGRES_USER', 'postgres'), password=setting('POSTGRES_PASSWORD'),
        dbname=setting('POSTGRES_DBNAME', 'test'))
    connection.autocommit = True
    connection.cursor().execute(POSTGRES)
    tap = taps / 'sdk-tap-postgres' / 'bin' / 'tap-postgres'
    batches = work / 'batches'
    batches.mkdir()
    config = work / 'sdk_postgres.json'
    config.write_text(json.dumps(dict(
        host=setting('POSTGRES_HOST', '127.0.0.1'), port=int(setting('POSTGRES_PORT', 15432)),
        user=setting('POSTGRES_USER', 'postgres'), password=setting('POSTGRES_PASSWORD'),
        database=setting('POSTGRES_DBNAME', 'test'), filter_schemas=['tap_src'],
        batch_config=dict(encoding=dict(format='jsonl', compression='gzip'),
                          storage=dict(root=f'file://{batches}', prefix='batch-')),
    )))
    catalog = json.loads(run_tap(tap, ['--config', config, '--discover']))
    for stream in catalog['streams']:
        incremental = stream['tap_stream_id'] == 'tap_src-orders'
        for entry in stream['metadata']:
            entry['metadata']['selected'] = True
            if entry['breadcrumb'] == [] and incremental:
                entry['metadata'].update({'replication-method': 'INCREMENTAL',
                                          'replication-key': 'placed_at'})
            elif entry['breadcrumb'] == []:
                entry['metadata']['replication-method'] = 'FULL_TABLE'
        if incremental:
            stream.update(replication_method='INCREMENTAL', replication_key='placed_at')
    path = work / 'sdk_postgres_catalog.json'
    path.write_text(json.dumps(catalog))
    output = run_tap(tap, ['--config', config, '--catalog', path])
    target = HERE / 'sdk_batches'
    shutil.rmtree(target, ignore_errors=True)
    target.mkdir()
    lines = []
    for line in output.splitlines():
        message = json.loads(line)
        if message.get('type') == 'BATCH':
            names = []
            for number, uri in enumerate(message['manifest'], 1):
                name = f"{message['stream']}-{number}.jsonl.gz"
                # Written again without the gzip header's time, so a new recording of the
                # same rows is the same file.
                rows = gzip.decompress(Path(uri.removeprefix('file://')).read_bytes())
                (target / name).write_bytes(gzip.compress(rows, mtime=0))
                names.append(f'file://{{BATCHES}}/{name}')
            line = line.replace(json.dumps(message['manifest'], separators=(',', ':')),
                                json.dumps(names, separators=(',', ':')))
            assert '{BATCHES}' in line, line
        lines.append(line)
    (HERE / 'sdk_tap_postgres_batch.jsonl').write_text('\n'.join(lines) + '\n')


def main():
    if os.getenv('TZ') != 'UTC':
        sys.exit('Run with TZ=UTC: tap-mongodb reads naive date-times in the machine zone.')
    taps = Path(os.environ['TAPS'])
    with tempfile.TemporaryDirectory() as folder:
        work = Path(folder)
        record_postgres(taps, work)
        record_mysql(taps, work)
        record_mongodb(taps, work)
        record_sdk_postgres(taps, work)


if __name__ == '__main__':
    main()
