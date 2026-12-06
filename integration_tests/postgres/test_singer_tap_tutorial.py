"""
docs/guides/singer-tap-to-postgres.mdx as written, without the tap: CI does not install
singer-io's taps, so the tap's output is the one recorded from tap-mysql 1.17.7
(integration_tests/singer_taps/tap_mysql.jsonl, stream `items`). The page's catalog
selection, its `postgres.json` (pointed at the test database) and its destination command
run as the page has them; the log line and the state the page shows are checked, and a
second run from the same output doubles nothing.
"""
import json
import os
import re
import shlex
import subprocess
from pathlib import Path

from integration_tests.postgres.test_integrations import singer_binary
from integration_tests.postgres.test_singer_tap_output import TAPS, last_bookmarks

PAGE = Path(__file__).resolve().parents[2] / 'docs' / 'guides' / 'singer-tap-to-postgres.mdx'


def page():
    return PAGE.read_text()


def json_file(text, name):
    return json.loads(re.search(rf'```json {re.escape(name)}\n(.*?)\n```', text, re.DOTALL)
                      .group(1))


def test_the_catalog_selection_selects_items_incrementally(tmp_path):
    script = re.search(r"python - <<'PY'\n(.*?)\nPY\n", page(), re.DOTALL).group(1)
    catalog = dict(streams=[dict(tap_stream_id='shop-items', metadata=[
        dict(breadcrumb=[], metadata={'selected-by-default': False}),
        dict(breadcrumb=['properties', 'id'], metadata={}),
    ])])
    (tmp_path / 'catalog.json').write_text(json.dumps(catalog))
    subprocess.run(['python3', '-c', script], cwd=tmp_path, check=True)
    [stream] = json.loads((tmp_path / 'catalog.json').read_text())['streams']
    assert stream['metadata'][0]['metadata'] == {
        'selected-by-default': False, 'selected': True,
        'replication-method': 'INCREMENTAL', 'replication-key': 'updated_at'}
    assert stream['metadata'][1]['metadata'] == {'selected': True}


def test_the_tap_pipes_into_postgresql_and_syncs_again(postgres_settings, pg, schema,
                                                       tmp_path):
    text = page()
    config = json_file(text, 'postgres.json')
    assert (config['schema'], config['table']) == ('shop', 'items')
    config.update(host=postgres_settings['host'], port=int(postgres_settings['port']),
                  username=postgres_settings['user'],
                  password=postgres_settings['password'],
                  database=postgres_settings['dbname'], schema=schema)
    (tmp_path / 'postgres.json').write_text(json.dumps(config))
    # The page's pipe, with the recorded output for the tap and the engine built here.
    pipe = re.search(r'```bash\n(~/taps/tap-mysql/bin/tap-mysql --config tap.json '
                     r'--properties catalog.json \\\n.*?)\n```', text, re.DOTALL).group(1)
    destination = pipe.split('| ', 1)[1]
    assert destination == ('mage-service singer destination postgresql --config postgres.json '
                           '--state state.json')
    command = (f'cat {shlex.quote(str(TAPS / "tap_mysql.jsonl"))} | '
               + destination.replace('mage-service', shlex.quote(str(singer_binary()))))
    env = dict(os.environ, TZ='UTC')

    first = subprocess.run(['bash', '-c', command], cwd=tmp_path, capture_output=True,
                           text=True, env=env, timeout=300)
    assert first.returncode == 0, first.stderr[-3000:]
    logged = re.search(r'```text\n(.*?)\n```', text, re.DOTALL).group(1)
    assert logged in first.stdout + first.stderr
    state = json.loads((tmp_path / 'state.json').read_text())
    assert state == last_bookmarks('tap_mysql')
    shown = json.loads(re.search(r'```json\n(\{"bookmarks".*?)\n```', text, re.DOTALL).group(1))
    # The page's state has the shop database's key; its form is the tap's.
    assert set(shown['bookmarks']['shop-items']) == set(state['bookmarks']['tap_src-items'])

    second = subprocess.run(['bash', '-c', command], cwd=tmp_path, capture_output=True,
                            text=True, env=env, timeout=300)
    assert second.returncode == 0, second.stderr[-3000:]
    with pg.cursor() as cursor:
        cursor.execute(f'SELECT count(*), count(DISTINCT id) FROM "{schema}".items')
        assert cursor.fetchone() == (3, 3)
    pg.rollback()


def test_a_singer_sdk_tap_in_batch_mode_pipes_its_files(postgres_settings, pg, schema,
                                                        tmp_path):
    """Step 5 as written, without the tap: its output is the one recorded from MeltanoLabs'
    tap-postgres 0.10.0 in batch mode (integration_tests/singer_taps/sdk_tap_postgres_batch
    .jsonl, stream `tap_src-orders`), its batch files in a folder of their own."""
    import shutil

    text = page()
    tap = json_file(text, 'sdk.json')
    assert tap['batch_config'] == {
        'encoding': {'format': 'jsonl', 'compression': 'gzip'},
        'storage': {'root': 'file:///tmp/mage-batches', 'prefix': 'batch-'}}
    config = json_file(text, 'postgres_copy.json')
    config.update(host=postgres_settings['host'], port=int(postgres_settings['port']),
                  username=postgres_settings['user'],
                  password=postgres_settings['password'],
                  database=postgres_settings['dbname'], schema=schema)
    (tmp_path / 'postgres_copy.json').write_text(json.dumps(config))
    pipe = re.search(r'(~/taps/sdk-tap-postgres/bin/tap-postgres --config sdk.json '
                     r'--catalog sdk_catalog.json \\\n.*?)\n```', text, re.DOTALL).group(1)
    destination = pipe.split('| ', 1)[1]
    assert destination == ('mage-service singer destination postgresql --config '
                           'postgres_copy.json --state sdk_state.json')
    batches = tmp_path / 'batches'
    shutil.copytree(TAPS / 'sdk_batches', batches)
    lines = [line.replace('{BATCHES}', str(batches)) for line in
             (TAPS / 'sdk_tap_postgres_batch.jsonl').read_text().splitlines()
             if '"stream":"tap_src-orders"' in line or '"type":"STATE"' in line]
    assert sum('"type":"BATCH"' in line for line in lines) == 1
    (tmp_path / 'output.jsonl').write_text('\n'.join(lines) + '\n')
    command = ('cat output.jsonl | '
               + destination.replace('mage-service', shlex.quote(str(singer_binary()))))
    run = subprocess.run(['bash', '-c', command], cwd=tmp_path, capture_output=True,
                         text=True, env=dict(os.environ, TZ='UTC'), timeout=300)
    assert run.returncode == 0, run.stderr[-3000:]
    with pg.cursor() as cursor:
        cursor.execute(f'SELECT count(*), sum(total) FROM "{schema}".items_copy')
        assert cursor.fetchone() == (250, 39218.75)
    pg.rollback()
