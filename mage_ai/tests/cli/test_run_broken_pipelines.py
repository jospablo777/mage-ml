"""
`mage run` on a pipeline it cannot run says why: a cycle printed a traceback, and a block
whose file is missing failed as having "no decorated functions" (L-021).
"""
import os

from typer.testing import CliRunner

from mage_ai.cli.main import app
from mage_ai.tests.base_test import DBTestCase


def write_pipeline(repo_path: str, uuid: str, blocks: str, kind: str = 'python') -> None:
    folder = os.path.join(repo_path, 'pipelines', uuid)
    os.makedirs(folder, exist_ok=True)
    with open(os.path.join(folder, 'metadata.yaml'), 'w') as file:
        file.write(f'blocks:\n{blocks}name: {uuid}\ntype: {kind}\nuuid: {uuid}\n')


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

    def test_a_data_integration_pipeline_is_sent_to_a_trigger(self):
        """It crashed with an UnboundLocalError: its blocks need the scheduler's
        per-stream configuration (I-1057)."""
        for folder, name, text in (
            ('data_loaders', 'pg_source.yaml', 'source: postgresql\nconfig: {}\n'),
            ('data_exporters', 'pg_destination.yaml', 'destination: postgresql\nconfig: {}\n'),
        ):
            os.makedirs(os.path.join(self.repo_path, folder), exist_ok=True)
            with open(os.path.join(self.repo_path, folder, name), 'w') as file:
                file.write(text)
        write_pipeline(self.repo_path, 'orders_sync', (
            '- {uuid: pg_source, name: pg_source, type: data_loader, language: yaml}\n'
            '- {uuid: pg_destination, name: pg_destination, type: data_exporter,'
            ' language: yaml, upstream_blocks: [pg_source]}\n'
        ), kind='integration')
        result = self.run_pipeline('orders_sync')
        self.assertEqual(result.exit_code, 2, result.output)
        self.assertIn('does not run data integration pipelines', result.output)
        self.assertIn('--type api', result.output)
        self.assertIn('mage runs wait', result.output)
        self.assertNotIn('UnboundLocalError', result.output)
