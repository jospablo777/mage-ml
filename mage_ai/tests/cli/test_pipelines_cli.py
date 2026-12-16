"""
`mage pipelines` (rust/mageml_cli/src/pipelines.rs, CLI4): list names each pipeline with its
blocks, triggers and last run; graph draws the blocks in layers with what each waits for;
validate finds unknown upstream blocks, cycles and missing files, each with its fix, and
exits 1; a mistyped name suggests the right one.
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import yaml

from mage_ai.tests.cli.test_rust_cli import binary


class PipelinesCliTest(unittest.TestCase):
    def setUp(self):
        self.binary = binary()
        if self.binary is None:
            if os.getenv('CI'):
                raise AssertionError('mage-cli is not installed')
            self.skipTest('mage-cli is not built')
        self.work = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.work, True)
        self.project = self.work / 'shop'
        (self.project / 'pipelines' / 'sales').mkdir(parents=True)
        (self.project / 'metadata.yaml').write_text('project_type: standalone\n')
        for folder, name in (('data_loaders', 'load'), ('transformers', 'clean'),
                             ('transformers', 'enrich'), ('data_exporters', 'save')):
            (self.project / folder).mkdir(exist_ok=True)
            kind = folder[:-1]
            (self.project / folder / f'{name}.py').write_text(
                f'@{kind}\ndef {name}(*args, **kwargs):\n    return None\n',
            )
        self.write('sales', [
            dict(uuid='load', type='data_loader', upstream_blocks=[]),
            dict(uuid='clean', type='transformer', upstream_blocks=['load']),
            dict(uuid='enrich', type='transformer', upstream_blocks=['load']),
            dict(uuid='save', type='data_exporter', upstream_blocks=['clean', 'enrich']),
        ])

    def write(self, name, blocks):
        folder = self.project / 'pipelines' / name
        folder.mkdir(parents=True, exist_ok=True)
        for block in blocks:
            block.setdefault('language', 'python')
        (folder / 'metadata.yaml').write_text(yaml.safe_dump(dict(
            name=name, uuid=name, type='python', blocks=blocks)))

    def cli(self, *args):
        env = dict(os.environ, MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{self.work}/none.db',
                   MAGE_CLI_PYTHON=sys.executable)
        return subprocess.run([self.binary, 'pipelines', *args], capture_output=True,
                              text=True, env=env, cwd=str(self.work), timeout=60)

    def test_list(self):
        answer = self.cli('list', str(self.project), '--json')
        self.assertEqual(answer.returncode, 0, answer.stderr)
        listed = json.loads(answer.stdout)['pipelines']
        self.assertEqual([(p['pipeline'], p['blocks']) for p in listed], [('sales', 4)])
        self.assertIn('never ran', self.cli('list', str(self.project)).stdout)

    def test_graph_in_layers(self):
        answer = self.cli('graph', str(self.project), 'sales')
        self.assertEqual(answer.returncode, 0, answer.stderr)
        lines = answer.stdout.splitlines()
        self.assertIn('4 blocks · 3 layers', lines[0])
        layer_two = [line for line in lines if line.rstrip().endswith('← load')]
        self.assertEqual(len(layer_two), 2)
        self.assertTrue(layer_two[0].lstrip().startswith('2 '))
        self.assertIn('← clean, enrich', answer.stdout)
        graph = json.loads(self.cli('graph', str(self.project), 'sales', '--json').stdout)
        self.assertEqual({b['uuid']: b['layer'] for b in graph['blocks']},
                         dict(load=1, clean=2, enrich=2, save=3))

    def test_show(self):
        metadata = self.project / 'pipelines' / 'sales' / 'metadata.yaml'
        config = yaml.safe_load(metadata.read_text())
        config.update(description='Daily sales', variables=dict(region='south', limit=500))
        metadata.write_text(yaml.safe_dump(config))
        answer = self.cli('show', str(self.project), 'sales', '--port', '6798')
        self.assertEqual(answer.returncode, 0, answer.stderr)
        out = answer.stdout
        self.assertIn('sales (python, 4 blocks)', out)
        self.assertIn('Daily sales', out)
        self.assertIn('Editor: http://localhost:6798/pipelines/sales/edit', out)
        save = next(line for line in out.splitlines() if line.startswith('save '))
        self.assertTrue(save.rstrip().endswith('clean, enrich'), save)
        self.assertIn('  limit = 500', out)
        self.assertIn('  region = south', out)
        self.assertIn('never ran', out)
        shown = json.loads(self.cli('show', str(self.project), 'sales', '--json').stdout)
        self.assertEqual(shown['variables'], dict(limit=500, region='south'))
        self.assertEqual([b['uuid'] for b in shown['pipeline']['blocks']],
                         ['load', 'clean', 'enrich', 'save'])
        self.assertEqual((shown['triggers'], shown['runs']), ([], []))
        typo = self.cli('show', str(self.project), 'saels')
        self.assertEqual(typo.returncode, 4)
        self.assertIn('Did you mean: sales?', typo.stderr)

    def test_validate(self):
        self.assertEqual(self.cli('validate', str(self.project), 'sales').returncode, 0)
        self.write('broken', [
            dict(uuid='a', type='transformer', upstream_blocks=['b']),
            dict(uuid='b', type='transformer', upstream_blocks=['a']),
            dict(uuid='c', type='transformer', upstream_blocks=['ghost']),
        ])
        answer = self.cli('validate', str(self.project), 'broken')
        self.assertEqual(answer.returncode, 1)
        for expected in ('waits for ghost', 'cycle', "a's file transformers/a.py is missing",
                         '→ Add ghost to the pipeline'):
            self.assertIn(expected, answer.stdout)

    def test_validate_reads_the_block_code(self):
        # It passed a file that does not parse, an unknown type and an unmarked function.
        (self.project / 'transformers' / 'clean.py').write_text('def clean(:\n')
        (self.project / 'transformers' / 'enrich.py').write_text('def enrich(df):\n    return df\n')
        self.write('odd', [
            dict(uuid='load', type='data_loader', upstream_blocks=[]),
            dict(uuid='clean', type='transformer', upstream_blocks=['load']),
            dict(uuid='enrich', type='transformer', upstream_blocks=['load']),
            dict(uuid='save', type='data_exportr', upstream_blocks=['clean']),
        ])
        answer = self.cli('validate', str(self.project), 'odd')
        self.assertEqual(answer.returncode, 1, answer.stdout)
        for expected in ("clean's file transformers/clean.py does not parse",
                         "enrich's file transformers/enrich.py has no function marked "
                         '@transformer',
                         'save has the type "data_exportr"'):
            self.assertIn(expected, answer.stdout)

    def test_a_mistyped_name_suggests_the_right_one(self):
        answer = self.cli('graph', str(self.project), 'saless')
        self.assertEqual(answer.returncode, 4)
        self.assertIn('Did you mean: sales?', answer.stderr)
        self.assertIn('mage help pipelines graph', answer.stderr)
