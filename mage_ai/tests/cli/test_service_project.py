"""`--project` of the service commands: a relative path, and a project only read."""
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from mage_ai.tests.base_test import TestCase

BLOCK = '''
@transformer
def same(messages, *args, **kwargs):
    return messages
'''


class ServiceProjectTest(TestCase):
    def setUp(self):
        super().setUp()
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name).resolve()
        project = self.folder / 'corner'
        files = {
            'metadata.yaml': 'project_type: standalone\nproject_uuid: corner\n',
            'data_loaders/source.yaml': json.dumps(dict(
                connector_type='kafka', bootstrap_server='broker:9092', topic='orders',
                consumer_group='g')),
            'transformers/same.py': BLOCK,
            'data_exporters/sink.yaml': json.dumps(dict(
                connector_type='kafka', bootstrap_server='broker:9092', topic='copies')),
            'pipelines/copy/metadata.yaml': json.dumps(dict(
                name='copy', uuid='copy', type='streaming', blocks=[
                    dict(uuid=uuid, name=uuid, type=kind, language=language,
                         upstream_blocks=up, downstream_blocks=down)
                    for uuid, kind, language, up, down in (
                        ('source', 'data_loader', 'yaml', [], ['same']),
                        ('same', 'transformer', 'python', ['source'], ['sink']),
                        ('sink', 'data_exporter', 'yaml', ['same'], []),
                    )
                ])),
            'pipelines/copy/samples/orders.jsonl': '{"n": 1}\n',
            'services/live/service.yaml': 'name: live\npipelines:\n- copy\n',
        }
        for name, content in files.items():
            (project / name).parent.mkdir(parents=True, exist_ok=True)
            (project / name).write_text(content)

    def run_command(self, command: str):
        env = {k: v for k, v in os.environ.items()
               if k not in ('ENV', 'MAGE_REPO_PATH', 'MAGE_DATABASE_CONNECTION_URL')}
        env.update(HOME=str(self.folder), MAGE_DATA_DIR=str(self.folder / 'data'))
        root = Path(__file__).resolve().parents[3]
        env['PYTHONPATH'] = str(root)
        return subprocess.run(
            [sys.executable, '-c', 'from mage_ai.cli.main import app; app()',
             'service', command, 'live', '--project', 'corner'],
            cwd=self.folder, env=env, capture_output=True, text=True, timeout=180,
        )

    def test_a_relative_project_works_and_reading_makes_no_database(self):
        for command, says in (('check', 'live is ready to build'),
                              ('test', '1 of 1 tests passed')):
            with self.subTest(command):
                result = self.run_command(command)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn(says, result.stdout)
                self.assertEqual([p for p in self.folder.rglob('*.db')], [])
