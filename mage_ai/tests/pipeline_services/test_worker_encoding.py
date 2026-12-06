"""
A service's Python worker reads block files as UTF-8 whatever the locale: Python source is
UTF-8, and a container with a Latin-1 locale read a block with "ñ" in it as Latin-1 (I-863).
"""
import json
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

BLOCK = '''
# Señal de prueba: comentarios y textos que no son ASCII.
if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import transformer


@transformer
def transform(*args, **kwargs):
    return {'ciudad': 'Zürich, São Paulo, 北京'}
'''

RUN = '''
import json, sys
from mage_ai.pipeline_services.runtime import worker

request = dict(block=dict(uuid='b', type='transformer', file=sys.argv[1], configuration={}),
               inputs=[], kwargs={}, output_dir=sys.argv[2])
print(json.dumps(worker.run_block(request), default=str))
'''


class WorkerEncodingTest(unittest.TestCase):
    def test_a_block_with_non_ascii_code_runs_under_a_latin1_locale(self):
        with tempfile.TemporaryDirectory() as folder:
            block = Path(folder) / 'b.py'
            block.write_text(textwrap.dedent(BLOCK), encoding='utf-8')
            env = dict(os.environ, LC_ALL='en_US.ISO8859-1', LANG='en_US.ISO8859-1',
                       PYTHONUTF8='0', PYTHONCOERCECLOCALE='0')
            done = subprocess.run(
                [sys.executable, '-X', 'utf8=0', '-c', RUN, str(block), str(Path(folder) / 'out')],
                env=env, capture_output=True, text=True, encoding='utf-8', timeout=300,
            )
            self.assertEqual(done.returncode, 0, done.stderr[-3000:])
            reply = json.loads(done.stdout.strip().splitlines()[-1])
            [output] = reply['outputs']
            # The value the block's code holds, not its Latin-1 reading ('ZÃ¼rich').
            value = json.loads(Path(output['path']).read_text(encoding='utf-8'))
            self.assertEqual(value, {'ciudad': 'Zürich, São Paulo, 北京'})
