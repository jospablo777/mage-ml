"""
docs/guides/pipelines/mask-personal-data.mdx as written: the page's block and datasets.yaml
in a new project, its run through the CLI, then the dataset and its output in ColumnAtlas
read as a viewer (email masked, its summary's counts as the page says, no filtering by it)
and as an editor, and the readers: admin variant.
"""
import asyncio
import os
import re
import shutil
import tempfile
from pathlib import Path
from unittest.mock import patch

import yaml

from mage_ai.api.operations.base import BaseOperation
from mage_ai.api.operations.constants import OperationType
from mage_ai.column_atlas.pool import WorkerPool
from mage_ai.column_atlas.service import ColumnAtlasService
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.data_preparation.repo_manager import init_repo
from mage_ai.orchestration.db.models.oauth import Role
from mage_ai.settings.repo import set_repo_path
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.factory import create_user

PAGE = (Path(__file__).resolve().parents[3] / 'docs' / 'guides' / 'pipelines'
        / 'mask-personal-data.mdx')


class MaskPersonalDataTutorialTest(DBTestCase):
    def call(self, user, **kwargs):
        return asyncio.run(BaseOperation(user=user, **kwargs).execute())

    def test_the_tutorial_runs_as_written(self):
        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        text = PAGE.read_text()
        named = dict(re.findall(r'```(?:yaml|python) ([\w.]+)\n(.*?)\n```', text, re.DOTALL))
        self.assertEqual(set(named), {'load_customers.py', 'datasets.yaml'})
        commands = [line for block in re.findall(r'```bash\n(.*?)\n```', text, re.DOTALL)
                    for line in block.splitlines()]
        self.assertIn('mage run crm customers_daily', commands)
        admin_variant = re.findall(r'```yaml\n(tags:.*?)\n```', text, re.DOTALL)[0]

        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, True)
        data_dir = patch.dict(os.environ, MAGE_DATA_DIR=os.path.join(folder, 'data'))
        data_dir.start()
        self.addCleanup(data_dir.stop)
        crm = os.path.join(folder, 'crm')
        init_repo(crm)
        self.addCleanup(set_repo_path, self.repo_path)
        set_repo_path(crm)
        pipeline = Pipeline.create('customers_daily', repo_path=crm)
        block = Block.create('load_customers', 'data_loader', crm, language='python',
                             pipeline=pipeline)
        Path(block.file_path).write_text(named['load_customers.py'] + '\n')
        ran = CliRunner().invoke(app, ['run', crm, 'customers_daily'])
        self.assertEqual(ran.exit_code, 0, ran.output)
        Path(crm, 'datasets.yaml').write_text(named['datasets.yaml'] + '\n')

        Role.create_default_roles()
        viewer = create_user(roles_new=[Role.get_role('Viewer')])
        editor = create_user(roles_new=[Role.get_role('Editor')])
        pool = WorkerPool(workers=1, timeout_seconds=60)
        self.addCleanup(pool.close)
        with patch('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION', True), \
                patch('mage_ai.api.policies.BasePolicy.REQUIRE_USER_AUTHENTICATION', True), \
                patch('mage_ai.column_atlas.service._service', ColumnAtlasService(pool)):
            detail = self.call(viewer, action=OperationType.DETAIL, resource='datasets',
                               pk='customers')
            self.assertNotIn('error', detail, detail.get('error'))
            columns = {c['name']: c for c in detail['dataset']['columns']}
            self.assertEqual((columns['email']['tags'], columns['email']['masked']),
                             (['pii'], True))
            self.assertEqual(columns['name']['suggested']['reason'], 'its name')
            source = dict(pipeline_uuid='customers_daily', block_uuid='load_customers',
                          block_run_id=detail['dataset']['block_run_id'])

            def atlas(user, action, **payload):
                return self.call(user, action=OperationType.CREATE,
                                 resource='column_atlas_queries',
                                 payload=dict(column_atlas_query=dict(
                                     action=action, source=source, **payload)))

            rows = atlas(viewer, 'rows', offset=0, limit=10, columns=[0, 1, 2])
            self.assertNotIn('error', rows, rows.get('error'))
            self.assertEqual([r[1] for r in rows['column_atlas_query']['result']['rows']],
                             ['***', '***', '***'])
            (summary,) = atlas(viewer, 'summaries', columns=[1])['column_atlas_query'][
                'result']['summaries']
            # "3 rows, 0 missing and 3 distinct, without values"
            self.assertEqual((summary['count'], summary['missing'], summary['distinct']),
                             (3, 0, 3))
            self.assertEqual(summary['top_values'], [])
            refused = atlas(viewer, 'count', view=dict(
                filters=[dict(column_id=1, op='eq', value='ana@example.com')]))
            self.assertEqual(refused['error']['code'], 403)
            editors = atlas(editor, 'rows', offset=0, limit=10, columns=[1])
            self.assertIn(['ana@example.com'],
                          editors['column_atlas_query']['result']['rows'])

            # readers: admin hides it from editors too.
            path = Path(crm, 'datasets.yaml')
            path.write_text(admin_variant + '\n' + path.read_text())
            self.assertEqual(yaml.safe_load(path.read_text())['tags'],
                             dict(pii=dict(readers='admin')))
            hidden = atlas(editor, 'rows', offset=0, limit=10, columns=[1])
            self.assertEqual([r[0] for r in hidden['column_atlas_query']['result']['rows']],
                             ['***', '***', '***'])
