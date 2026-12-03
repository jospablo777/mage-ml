"""
The api Singer source (`mage-service singer source api`, ADR-0050) against what MageML's
Python source wrote for the same answers of a local HTTP server (recorded in
singer_expected/api_source.json while it existed): the discovered catalog, and every SCHEMA
and RECORD line with its keys sorted and its numbers as their text.

What the server answered decides how it is read, as libmagic decided it for the Python
source: CSV (with or without a header, any separator, gzipped), JSON lists of objects, of
lists or of values (with response_parser and columns), and Excel workbooks. An echo endpoint
shows the request the source made: method, query, payload and headers.
"""
import gzip
import http.server
import io
import json
import subprocess
import sys
import threading
import urllib.parse
from pathlib import Path

import pytest

from integration_tests.postgres.test_integrations import singer_binary
from integration_tests.singer_expected import expected

SOURCE = (Path(__file__).resolve().parents[2] / 'mage_integrations' / 'mage_integrations'
          / 'sources' / 'api' / '__init__.py')


def workbook():
    import datetime as dt

    from openpyxl import Workbook

    book = Workbook()
    sheet = book.active
    sheet.append(['id', 'name', 'amount', 'when', 'flag', 'note'])
    sheet.append([1, 'ann', 1.5, dt.datetime(2024, 1, 2, 3, 4, 5), True, None])
    sheet.append([2, 'bob', 2, dt.date(2024, 2, 29), False, 'x'])
    sheet.append([3, None, None, None, None, 'y'])
    body = io.BytesIO()
    book.save(body)
    return body.getvalue()


FIXTURES = Path(__file__).parent / 'fixtures'

ANSWERS = {
    # The Python source's own test files.
    '/coins': (FIXTURES / 'coins.json').read_bytes(),
    '/sheet_csv': (FIXTURES / 'sheet.csv').read_bytes(),
    '/sheet_tsv': (FIXTURES / 'sheet.tsv').read_bytes(),
    '/sheet_xlsx': (FIXTURES / 'sheet.xlsx').read_bytes(),
    '/csv': b'id,name,score,flag\n1,ann,1.5,true\n2,"b, ob",,false\n3,,7,TRUE\n',
    '/csv_noheader': b'1,ann,1.5\n2,bob,2\n',
    '/tsv': b'id\tname\n1\tann\n2\tbob\n',
    '/csv_gz': gzip.compress(b'id,name\n1,ann\n2,bob\n'),
    '/json': json.dumps([
        {'id': 1, 'name': 'ann', 'score': 1.5, 'ok': True, 'tags': ['a'], 'meta': {'k': 1},
         'mixed': 1, 'big': 2**70, 'none': None, 'ints_floats': 1},
        {'id': 2, 'name': 'ñ "q"', 'score': None, 'ok': None, 'tags': [], 'meta': None,
         'mixed': 'x', 'big': None, 'none': None, 'ints_floats': 2.5, 'later': 'only here'},
    ]).encode(),
    '/json_nested': json.dumps({'data': {'items': [{'n': 1}, {'n': 2}], 'meta': [
        {'rows': [{'x': 'first'}]}]}}).encode(),
    '/json_lists': json.dumps([[1, 'a'], [2, 'b', 'extra'], [3]]).encode(),
    '/json_values': json.dumps([1, 2, 3]).encode(),
    '/json_text': json.dumps('just text').encode(),
    '/xlsx': workbook(),
    '/html': b'<!DOCTYPE html><html><body>not data</body></html>',
}


class Server(http.server.BaseHTTPRequestHandler):
    def answer(self, body=None):
        path = urllib.parse.urlsplit(self.path).path
        if path == '/echo':
            echo = dict(method=self.command, path=path,
                        query=urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query),
                        body=body.decode() if body else None,
                        user_agent=self.headers.get('User-Agent'),
                        token=self.headers.get('X-Token'),
                        content_type=self.headers.get('Content-Type'))
            data = json.dumps([echo]).encode()
        elif path in ANSWERS:
            data = ANSWERS[path]
        else:
            self.send_response(404)
            self.end_headers()
            return
        self.send_response(200)
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self.answer()

    def do_POST(self):
        length = int(self.headers.get('Content-Length') or 0)
        self.answer(self.rfile.read(length))

    def log_message(self, *args):
        pass


@pytest.fixture(scope='module')
def server():
    httpd = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Server)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    yield f'http://127.0.0.1:{httpd.server_address[1]}'
    httpd.shutdown()


def run(program, config, arguments, timeout=120):
    command = ([sys.executable, str(SOURCE)] if program == 'python'
               else [str(singer_binary()), 'singer', 'source', 'api'])
    return subprocess.run([*command, '--config_json', json.dumps(config), *arguments],
                          capture_output=True, text=True, timeout=timeout)


def number(text):
    return f'#number:{text}'


def outcome(program, config, tmp_path):
    """The catalog and the sync's lines, or that the source failed."""
    found = run(program, config, ['--discover'])
    if found.returncode != 0:
        return 'fails'
    text = found.stdout
    catalog = json.loads(text[text.index('{'):text.rindex('}') + 1])
    for entry in catalog['streams']:
        for item in entry['metadata']:
            item['metadata']['selected'] = True
    path = tmp_path / f'catalog_{program}.json'
    path.write_text(json.dumps(catalog))
    result = run(program, config, ['--catalog', str(path)])
    if result.returncode != 0:
        return dict(catalog=catalog['streams'], sync='fails')
    lines = [json.dumps(json.loads(line, parse_float=number, parse_int=number,
                                   parse_constant=number), sort_keys=True, ensure_ascii=False)
             for line in result.stdout.splitlines()
             if line.startswith(('{"type": "SCHEMA"', '{"type": "RECORD"', '{"type": "STATE"'))]
    return dict(catalog=catalog['streams'], lines=lines)


CASES = {
    'csv': dict(path='/csv', has_header=True),
    'csv_noheader': dict(path='/csv_noheader'),
    'tsv': dict(path='/tsv', separator='\t', has_header=True),
    'csv_gz': dict(path='/csv_gz', has_header=True),
    'json': dict(path='/json'),
    'json_parser': dict(path='/json_nested', response_parser='data.items'),
    'json_parser_index': dict(path='/json_nested', response_parser='data.meta[0].rows'),
    'json_lists': dict(path='/json_lists'),
    'json_values_columns': dict(path='/json_values', columns=['n']),
    'json_text': dict(path='/json_text'),
    'xlsx': dict(path='/xlsx', has_header=True),
    'xlsx_noheader': dict(path='/xlsx'),
    'html': dict(path='/html'),
    # A URL with its own query: test_singer_source.py (the Python source mangled it).
    'echo_get': dict(path='/echo', query={'b': '3', 'c': 'x y'},
                     headers={'X-Token': 'secret'}),
    'echo_post': dict(path='/echo', method='post', payload={'k': 'v', 'n': 1}),
    'missing': dict(path='/missing'),
    'coins': dict(path='/coins'),
    'sheet_csv': dict(path='/sheet_csv', has_header=True),
    'sheet_tsv': dict(path='/sheet_tsv', separator='\t', has_header=True),
    'sheet_xlsx': dict(path='/sheet_xlsx', has_header=True),
}


@pytest.mark.parametrize('case', sorted(CASES))
def test_answers_read_as_the_python_source_read_them(server, tmp_path, case):
    settings = dict(CASES[case])
    config = dict(url=server + settings.pop('path'), **settings)
    check = expected('api_source', case, lambda: outcome('python', config, tmp_path))
    got = outcome('rust', config, tmp_path)
    if case == 'xlsx_noheader':
        # pandas named the columns 0, 1, ...: the Python source's metadata held them as
        # numbers, which matched no property, so its SCHEMA line had no columns (I-743).
        # The records and the column types are the same.
        def types(result):
            return {k: v['type'] for k, v in
                    result['catalog'][0]['schema']['properties'].items()}

        assert types(got) == types(check)
        assert got['lines'][1:] == check['lines'][1:]
        assert '"properties": {}' in check['lines'][0]
        assert json.loads(got['lines'][0])['schema']['properties'] == \
            check['catalog'][0]['schema']['properties']
        return
    assert got == check


def test_the_connection_test(server):
    def compute(program):
        return dict(
            good=run(program, dict(url=server + '/csv'), ['--test_connection']).returncode,
            missing=run(program, dict(url=server + '/missing'),
                        ['--test_connection']).returncode != 0,
        )

    want = expected('api_source', 'connection_test', lambda: compute('python'))
    assert compute('rust') == want
