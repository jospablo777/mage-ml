"""
The SFTP Singer source (`mage-service singer source sftp`, ADR-0050) against what MageML's
Python source wrote for the same files, catalog and state, on the compose SSH bastion
(recorded in singer_expected/sftp_source.json while it existed): the discovered catalog, and
every SCHEMA, RECORD and STATE line with its keys sorted and its numbers as their text.

Files get fixed times (utime), so the lines are the same on every run. The server lists a
folder in its own order, which the Python source followed: records and states are compared
as sorted lists. Typing from the newest file's first 1,000 rows (Python's int() and float()),
date_overrides, singer's Transformer (null tried last, commas taken out of numbers), extra
fields, short rows, blank lines, delimiters, sanitized headers, encodings, skip_rows, gzip and
zip, nested folders, and incremental syncs by modified_since. (GPG files failed in the Python
source: test_singer_source.py.)
"""
import gzip
import io
import json
import os
import subprocess
import sys
import zipfile
from pathlib import Path

from integration_tests.postgres.test_integrations import singer_binary
from integration_tests.singer_expected import expected

SOURCE = (Path(__file__).resolve().parents[2] / 'mage_integrations' / 'mage_integrations'
          / 'sources' / 'sftp' / '__init__.py')
DAY = 86_400
# 2024-01-01T00:00:00Z
EPOCH = 1_704_067_200

ORDERS_OLD = (
    'id,amount,mixed,commas,spaced,under,empty,day,note\n'
    '1,1.5,1,"1,000", 7 ,1_000,,2024-01-02,plain\n'
    '2,2,x,2,8,2,,2024-01-03 10:00:00,"multi\nline"\n'
)
ORDERS_NEW = (
    'id,amount,mixed,commas,spaced,under,empty,day,note\n'
    '3,1e3,3,"3,500",9,3,,03/04/2024,ñ\n'
    '\n'
    '4,1_000.5,4,4,10,4,,not a date,extra,fields,here\n'
    '5,-0.5,5\n'
    '6,+2.5,6,6,11,6,,2024-02-29T23:59:59+02:00,"q""q"\n'
)


def config_of(sftp, tables, **extra):
    return {**dict(host=sftp['host'], port=sftp['port'], username=sftp['user'],
                   password=sftp['password'], start_date='2000-01-01T00:00:00Z',
                   tables=tables), **extra}


def run(program, config, arguments, env=None, timeout=300):
    command = ([sys.executable, str(SOURCE)] if program == 'python'
               else [str(singer_binary()), 'singer', 'source', 'sftp'])
    return subprocess.run([*command, '--config_json', json.dumps(config), *arguments],
                          capture_output=True, text=True, timeout=timeout,
                          env=None if env is None else {**os.environ, **env})


def number(text):
    return f'#number:{text}'


def data_lines(result, folder, scrub_files=False):
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-3000:]
    lines = []
    for line in result.stdout.splitlines():
        if not line.startswith(('{"type": "SCHEMA"', '{"type": "RECORD"', '{"type": "STATE"')):
            continue
        message = json.loads(line, parse_float=number, parse_int=number,
                             parse_constant=number)
        if scrub_files and message['type'] == 'RECORD':
            message['record']['_sdc_source_file'] = '<decrypted file>'
        lines.append(json.dumps(message, sort_keys=True, ensure_ascii=False)
                     .replace(folder, '<folder>'))
    return lines


def by_kind(lines):
    """SCHEMA lines in order; RECORD and STATE lines sorted (the server's listing order)."""
    return dict(
        schema=[line for line in lines if '"type": "SCHEMA"' in line],
        records=sorted(line for line in lines if '"type": "RECORD"' in line),
        states=sorted(set(line for line in lines if '"type": "STATE"' in line)),
    )


def discovered(program, config, folder, env=None):
    found = run(program, config, ['--discover'], env=env)
    assert found.returncode == 0, found.stdout[-3000:] + found.stderr[-3000:]
    text = found.stdout
    catalog = json.loads(text[text.index('{'):text.rindex('}') + 1])
    return json.loads(json.dumps(catalog).replace(folder, '<folder>')), catalog


def selected(catalog, tmp_path, program):
    for entry in catalog['streams']:
        for item in entry['metadata']:
            item['metadata']['selected'] = True
    path = tmp_path / f'catalog_{program}.json'
    path.write_text(json.dumps(catalog))
    return path


def check(key, compute):
    want = expected('sftp_source', key, lambda: compute('python'))
    assert compute('rust') == want


def test_tables_typed_and_synced(sftp, tmp_path):
    folder = sftp['folder']
    sftp['put']('orders/2024-01-01.csv', ORDERS_OLD, EPOCH)
    sftp['put']('orders/later/2024-01-05.csv', ORDERS_NEW, EPOCH + 4 * DAY)
    sftp['put']('orders/notes.txt', 'n\n1\n', EPOCH + 9 * DAY)
    sftp['put']('pipes/a.psv', '1st Name|Total $|Ünïcode Key\nann|1|x\nbob|2.5|y\n',
                EPOCH)
    sftp['put']('latin/a.csv', 'name,n\ncafé crème,1\n'.encode('latin-1'), EPOCH)
    sftp['put']('skip/a.csv', 'report title\ngenerated today\nn,s\n1,a\n2,b\n', EPOCH)
    sftp['put']('gz/a.csv.gz', gzip.compress(b'n,s\n1,a\n2,b\n'), EPOCH)
    archive = io.BytesIO()
    with zipfile.ZipFile(archive, 'w') as file:
        file.writestr('one.csv', 'n,s\n1,a\n')
        file.writestr('two.csv', 'n,s\n2,b\n3,c\n')
    sftp['put']('zip/a.zip', archive.getvalue(), EPOCH)
    sftp['put']('keyed/a.csv', 'id,v\n1,a\n2,b\n', EPOCH)
    tables = [
        dict(table_name='orders', search_prefix=f'{folder}/orders', search_pattern=r'\.csv$',
             delimiter=',', date_overrides=['day']),
        dict(table_name='pipes', search_prefix=f'{folder}/pipes', search_pattern='psv',
             delimiter='|', sanitize_header=True),
        dict(table_name='latin', search_prefix=f'{folder}/latin', search_pattern='csv',
             delimiter=',', encoding='latin-1'),
        dict(table_name='skip', search_prefix=f'{folder}/skip', search_pattern='csv',
             delimiter=',', skip_rows=2),
        dict(table_name='gz', search_prefix=f'{folder}/gz', search_pattern='gz',
             delimiter=','),
        dict(table_name='zip', search_prefix=f'{folder}/zip', search_pattern='zip',
             delimiter=','),
        dict(table_name='keyed', search_prefix=f'{folder}/keyed', search_pattern='csv',
             delimiter=',', key_properties=['id']),
        dict(table_name='nothing', search_prefix=f'{folder}/orders', search_pattern='none',
             delimiter=','),
    ]
    config = config_of(sftp, tables)

    def compute(program):
        shown, catalog = discovered(program, config, folder)
        path = selected(catalog, tmp_path, program)
        streams = {}
        for entry in catalog['streams']:
            name = entry['tap_stream_id']
            result = run(program, config, ['--catalog', str(path), '--selected_streams_json',
                                           json.dumps([name])])
            streams[name] = by_kind(data_lines(result, folder))
        return dict(catalog=sorted(shown['streams'], key=lambda s: s['tap_stream_id']),
                    streams=streams)

    check('tables', compute)


def test_incremental_syncs_read_newer_files(sftp, tmp_path):
    """From a state's modified_since, only files modified after it; a STATE per file."""
    folder = sftp['folder']
    for day in range(3):
        sftp['put'](f'inc/{day}.csv', f'n\n{day}\n', EPOCH + day * DAY)
    config = config_of(sftp, [dict(table_name='inc', search_prefix=f'{folder}/inc',
                                   search_pattern='csv', delimiter=',')],
                       start_date='2024-01-01T12:00:00Z')

    def compute(program):
        _, catalog = discovered(program, config, folder)
        path = selected(catalog, tmp_path, program)
        first = run(program, config, ['--catalog', str(path)])
        state = {'bookmarks': {'inc': {'modified_since': '2024-01-02T00:00:00+00:00'}}}
        second = run(program, config, ['--catalog', str(path), '--state_json',
                                       json.dumps(state)])
        return dict(first=by_kind(data_lines(first, folder)),
                    second=by_kind(data_lines(second, folder)))

    check('incremental', compute)
