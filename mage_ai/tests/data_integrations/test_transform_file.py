"""
transform_file runs a transformer block over a stream's Singer lines, in the server and in
exported services (the same code). The lines are rewritten in place only when every call
succeeded.
"""
import json
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

from mage_integrations.transformers.records import transform_file

SCHEMA = {'type': 'SCHEMA', 'stream': 'orders', 'key_properties': ['id'],
          'schema': {'properties': {'id': {'type': ['integer']},
                                    'name': {'type': ['null', 'string']}}}}


def lines(records, state=True):
    out = [SCHEMA] + [{'type': 'RECORD', 'stream': 'orders', 'record': r} for r in records]
    if state:
        out.append({'type': 'STATE', 'value': {'bookmarks': {'orders': {'id': 9}}}})
    return '\n'.join(json.dumps(m, ensure_ascii=False) for m in out) + '\n'


class TransformFileTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / 'orders.jsonl'

    def run_file(self, call, per_call=2, records=None):
        records = records if records is not None else [
            dict(id=i, name=f'n{i}') for i in range(5)]
        self.path.write_text(lines(records), encoding='utf-8')
        said = []
        counts = transform_file(str(self.path), call, per_call, {}, 'orders', said.append)
        messages = [json.loads(line) for line in self.path.read_text().splitlines()]
        return counts, messages, said

    def test_records_go_through_in_calls_of_per_call(self):
        sizes = []

        def call(frame):
            sizes.append(len(frame))
            frame['name'] = frame['name'].str.upper()
            return frame

        counts, messages, _ = self.run_file(call)
        self.assertEqual(counts, (5, 5))
        self.assertEqual(sizes, [2, 2, 1])
        self.assertEqual([m['record']['name'] for m in messages if m['type'] == 'RECORD'],
                         ['N0', 'N1', 'N2', 'N3', 'N4'])
        # The SCHEMA first, the STATE after the records it follows.
        self.assertEqual([m['type'] for m in messages][0], 'SCHEMA')
        self.assertEqual(messages[-1]['type'], 'STATE')

    def test_a_new_column_reaches_the_schema(self):
        def call(frame):
            frame['total'] = frame['id'] * 2.5
            return frame

        _, messages, _ = self.run_file(call)
        schema = messages[0]
        self.assertEqual(schema['type'], 'SCHEMA')
        self.assertIn('total', schema['schema']['properties'])
        self.assertEqual(messages[1]['record']['total'], 0.0)

    def test_a_block_without_a_transformer_passes_the_records(self):
        counts, messages, _ = self.run_file(lambda frame: None)
        self.assertEqual(counts, (5, 5))
        self.assertEqual(messages[0], SCHEMA)

    def test_a_failing_transformer_leaves_the_lines_as_they_were(self):
        def call(frame):
            raise ValueError('bad row')

        records = [dict(id=1, name='a'), dict(id=2, name='b'), dict(id=3, name='c')]
        self.path.write_text(lines(records), encoding='utf-8')
        before = self.path.read_bytes()
        with self.assertRaises(ValueError) as raised:
            transform_file(str(self.path), call, 2, {}, 'orders', lambda _: None)
        self.assertIn('Records per call', ' '.join(getattr(raised.exception, '__notes__', [])))
        self.assertEqual(self.path.read_bytes(), before)

    def test_rows_filtered_out_keep_the_schema_and_state(self):
        counts, messages, _ = self.run_file(lambda frame: frame.iloc[0:0])
        self.assertEqual(counts, (5, 0))
        self.assertEqual([m['type'] for m in messages], ['SCHEMA', 'STATE'])

    def test_lines_are_utf8_whatever_the_locale(self):
        """A Latin-1 locale read the engine's UTF-8 lines as Latin-1 and wrote them back
        as mojibake (I-859)."""
        records = [dict(id=1, name='zürich ñ 北京')]
        self.path.write_text(lines(records), encoding='utf-8')
        script = textwrap.dedent(f'''
            from mage_integrations.transformers.records import transform_file
            transform_file({str(self.path)!r}, lambda f: f, 1, {{}}, 'orders', print)
        ''')
        env = dict(os.environ, LC_ALL='en_US.ISO8859-1', LANG='en_US.ISO8859-1',
                   PYTHONUTF8='0', PYTHONCOERCECLOCALE='0')
        done = subprocess.run([sys.executable, '-X', 'utf8=0', '-c', script], env=env,
                              capture_output=True, text=True, encoding='utf-8')
        self.assertEqual(done.returncode, 0, done.stderr)
        messages = [json.loads(line)
                    for line in self.path.read_text(encoding='utf-8').splitlines()]
        self.assertEqual(messages[1]['record']['name'], 'zürich ñ 北京')
