"""
`mage run` on a pipeline it cannot run says why: a cycle printed a traceback, and a block
whose file is missing failed as having "no decorated functions" (L-021).
"""
import os

from typer.testing import CliRunner

from mage_ai.cli.main import app
from mage_ai.tests.base_test import DBTestCase


def write_pipeline(repo_path: str, uuid: str, blocks: str) -> None:
    folder = os.path.join(repo_path, 'pipelines', uuid)
    os.makedirs(folder, exist_ok=True)
    with open(os.path.join(folder, 'metadata.yaml'), 'w') as file:
        file.write(f'blocks:\n{blocks}name: {uuid}\ntype: python\nuuid: {uuid}\n')


class BrokenPipelineRunTest(DBTestCase):
    def run_pipeline(self, uuid: str):
        return CliRunner().invoke(app, ['run', self.repo_path, uuid])

    def test_a_cycle_is_named_without_a_traceback(self):
        write_pipeline(self.repo_path, 'orders_cycle', (
            '- {uuid: clean, name: clean, type: transformer, language: python,'
            ' upstream_blocks: [score], downstream_blocks: [score]}\n'
            '- {uuid: score, name: score, type: transformer, language: python,'
            ' upstream_blocks: [clean], downstream_blocks: [clean]}\n'
        ))
        result = self.run_pipeline('orders_cycle')
        self.assertEqual(result.exit_code, 2, result.output)
        self.assertIn('A cycle was detected', result.output)
        self.assertIn('mage pipelines validate', result.output)
        self.assertNotIn('Traceback', result.output)

    def test_a_missing_block_file_is_named(self):
        write_pipeline(self.repo_path, 'orders_missing', (
            '- {uuid: load_orders_gone, name: load_orders_gone, type: data_loader,'
            ' language: python, upstream_blocks: [], downstream_blocks: []}\n'
        ))
        result = self.run_pipeline('orders_missing')
        self.assertNotEqual(result.exit_code, 0, result.output)
        self.assertIn(
            "Block load_orders_gone's file data_loaders/load_orders_gone.py is missing",
            result.output,
        )
        self.assertNotIn('does not have any decorated functions', result.output)
