"""
Tagged columns masked where stored outputs are read (column_tags.py): the block output and
run output APIs, a block run's logs, the output's analysis and the CSV download, for a
viewer; an editor reads them as they are.
"""
import json
import textwrap
from pathlib import Path
from unittest.mock import patch

from tornado.testing import AsyncHTTPTestCase
from tornado.web import Application

from mage_ai.api.operations.base import BaseOperation
from mage_ai.api.operations.constants import OperationType
from mage_ai.authentication.oauth2 import encode_token, generate_access_token
from mage_ai.data_preparation import datasets
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration.db.models.oauth import Oauth2Application, Role
from mage_ai.orchestration.fusion_verify import run_in_process
from mage_ai.orchestration.triggers.api import trigger_pipeline
from mage_ai.server.api.blocks import ApiPipelineBlockAnalysisHandler
from mage_ai.server.api.downloads import ApiDownloadHandler
from mage_ai.settings import OAUTH2_APPLICATION_CLIENT_ID
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.factory import create_user

LOAD = '''
import pandas as pd


@data_loader
def load(*args, **kwargs):
    print('loaded the customers, first ana@example.com')
    return pd.DataFrame({
        'email': ['ana@example.com', 'bo@example.com', None],
        'country': ['CR', 'MX', 'CR'],
    })
'''


class Setup:
    def make(self):
        self.addCleanup(lambda: Path(self.repo_path, datasets.FILE).unlink(missing_ok=True))
        self.pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        block = Block.create(f'{self.pipeline.uuid}_load', 'data_loader', self.repo_path,
                             pipeline=self.pipeline)
        Path(block.file_path).write_text(textwrap.dedent(LOAD))
        self.block_uuid = block.uuid
        self.pipeline = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)
        datasets.register(self.repo_path, dict(
            id='customers', pipeline=self.pipeline.uuid, block=self.block_uuid,
            columns=dict(email=['pii'])))
        run = run_in_process(trigger_pipeline(self.pipeline.uuid, variables={}),
                             log=lambda _line: None)
        self.assertEqual(run.status, 'completed')
        self.block_run = next(b for b in run.block_runs if b.block_uuid == self.block_uuid)
        # And in the notebook, whose outputs the block output API, the analysis and the
        # download without a run read.
        self.pipeline.get_block(self.block_uuid).execute_sync(analyze_outputs=True)
        Role.create_default_roles()
        self.viewer = create_user(roles_new=[Role.get_role('Viewer')])
        self.editor = create_user(roles_new=[Role.get_role('Editor')])


class ColumnMaskingApiTest(Setup, DBTestCase):
    def setUp(self):
        super().setUp()
        self.make()
        for target in ('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION',
                       'mage_ai.api.policies.BasePolicy.REQUIRE_USER_AUTHENTICATION'):
            patcher = patch(target, True)
            patcher.start()
            self.addCleanup(patcher.stop)

    def call(self, user, **kwargs):
        import asyncio

        return asyncio.run(BaseOperation(user=user, **kwargs).execute())

    def emails(self, outputs):
        found = []
        for output in outputs:
            sample = output.get('sample_data') or {}
            if 'email' in (sample.get('columns') or []):
                position = sample['columns'].index('email')
                found += [row[position] for row in sample['rows']]
        return found

    def test_block_outputs(self):
        for user, expected in ((self.viewer, ['***', '***', None]),
                               (self.editor, ['ana@example.com', 'bo@example.com', None])):
            with self.subTest(user=user.username):
                response = self.call(user, action=OperationType.DETAIL,
                                     resource='block_outputs', pk=self.block_uuid,
                                     query=dict(pipeline_uuid=[self.pipeline.uuid]))
                self.assertNotIn('error', response, response.get('error'))
                self.assertEqual(self.emails(response['block_output']['outputs']), expected)

    def test_run_outputs_and_logs(self):
        outputs = self.call(self.viewer, action=OperationType.LIST, resource='outputs',
                            resource_parent='block_runs',
                            resource_parent_id=self.block_run.id)
        self.assertNotIn('error', outputs, outputs.get('error'))
        self.assertEqual(self.emails(outputs['outputs']), ['***', '***', None])

        for user, shown in ((self.viewer, False), (self.editor, True)):
            with self.subTest(user=user.username):
                logs = self.call(user, action=OperationType.LIST, resource='logs',
                                 resource_parent='block_runs',
                            resource_parent_id=self.block_run.id)
                self.assertNotIn('error', logs, logs.get('error'))
                text = json.dumps(logs['logs'])
                self.assertIn('loaded the customers', text)
                self.assertEqual(len(logs['logs'][0]['block_run_logs']), 1)
                self.assertEqual('ana@example.com' in text, shown)

    def test_change_previews(self):
        # A preview's comparison lists sample keys of the rows that differ, and texts that
        # quote values; viewers saw the emails in them.
        from mage_ai.orchestration import previews

        previews.write(self.pipeline, dict(
            id='p1', pipeline_uuid=self.pipeline.uuid, baseline_run_id=1, state='done',
            created_at='2026-12-06T00:00:00', error='failed near ana@example.com',
            blocks=[dict(
                block_uuid=self.block_uuid, status='run',
                error='KeyError: bo@example.com',
                outputs=dict(
                    output_0=dict(result='differs', diff=dict(
                        keys=['email'], added=1, removed=0, changed=1, unchanged=1,
                        samples=dict(added=[dict(email='new@example.com')],
                                     changed=[dict(email='ana@example.com')], removed=[]),
                    )),
                    output_1=dict(result='differs',
                                  detail='[left]: [ana@example.com]\n[right]: [x@example.com]'),
                ),
            )],
        ))
        for user, masked in ((self.viewer, True), (self.editor, False)):
            with self.subTest(user=user.username):
                response = self.call(user, action=OperationType.DETAIL,
                                     resource='change_previews', pk='p1',
                                     query=dict(pipeline_uuid=[self.pipeline.uuid]))
                self.assertNotIn('error', response, response.get('error'))
                preview = response['change_preview']
                block = preview['blocks'][0]
                samples = block['outputs']['output_0']['diff']['samples']
                detail = block['outputs']['output_1']['detail']
                text = json.dumps(preview)
                if masked:
                    self.assertEqual(samples['added'], [dict(email='***')])
                    self.assertEqual(samples['changed'], [dict(email='***')])
                    self.assertNotIn('@example.com', text)
                    self.assertIn('hidden', detail)
                else:
                    self.assertEqual(samples['changed'], [dict(email='ana@example.com')])
                    self.assertIn('ana@example.com', detail)
                    self.assertIn('bo@example.com', block['error'])
                listed = self.call(user, action=OperationType.LIST, resource='change_previews',
                                   query=dict(pipeline_uuid=[self.pipeline.uuid]))
                self.assertNotIn('error', listed, listed.get('error'))
                self.assertEqual(
                    '@example.com' in json.dumps(listed['change_previews']), not masked)

    def test_settings_that_cannot_be_read_show_nothing(self):
        path = Path(self.repo_path, datasets.FILE)
        path.write_text('tags: [pii]\n' + path.read_text())
        response = self.call(self.viewer, action=OperationType.DETAIL, resource='block_outputs',
                             pk=self.block_uuid, query=dict(pipeline_uuid=[self.pipeline.uuid]))
        self.assertEqual(response['error']['code'], 400)
        self.assertIn('Outputs are not shown until it is fixed', response['error']['message'])
        logs = self.call(self.viewer, action=OperationType.LIST, resource='logs',
                         resource_parent='block_runs',
                            resource_parent_id=self.block_run.id)
        self.assertNotIn('ana@example.com', json.dumps(logs['logs']))


class ColumnMaskingHandlersTest(Setup, AsyncHTTPTestCase, DBTestCase):
    def setUp(self):
        DBTestCase.setUp(self)
        AsyncHTTPTestCase.setUp(self)
        self.make()
        for target in ('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION',
                       'mage_ai.server.api.downloads.REQUIRE_USER_AUTHENTICATION',
                       'mage_ai.settings.REQUIRE_USER_AUTHENTICATION'):
            patcher = patch(target, True)
            patcher.start()
            self.addCleanup(patcher.stop)

    def get_app(self):
        return Application([
            (r'/api/pipelines/(?P<pipeline_uuid>\w+)/block_outputs/(?P<block_uuid>[\w\-]+)'
             r'/downloads', ApiDownloadHandler),
            (r'/api/pipelines/(\w+)/blocks/([\w\-]+)/analyses', AnalysesWithUser),
        ])

    def cookie(self, user):
        client = Oauth2Application.query_client(OAUTH2_APPLICATION_CLIENT_ID) or \
            Oauth2Application.create(client_id=OAUTH2_APPLICATION_CLIENT_ID, name='frontend')
        token = generate_access_token(user, client)
        return f'oauth_token={encode_token(token.token, token.expires)}'

    def test_the_csv_download(self):
        path = f'/api/pipelines/{self.pipeline.uuid}/block_outputs/{self.block_uuid}/downloads'
        viewer = self.fetch(path, headers={'Cookie': self.cookie(self.viewer)})
        self.assertEqual(viewer.code, 200, viewer.body)
        self.assertEqual(viewer.body.decode().splitlines(),
                         ['email,country', '***,CR', '***,MX', ',CR'])
        editor = self.fetch(path, headers={'Cookie': self.cookie(self.editor)})
        self.assertIn('ana@example.com', editor.body.decode())

    def test_the_analysis(self):
        path = f'/api/pipelines/{self.pipeline.uuid}/blocks/{self.block_uuid}/analyses'
        for user, shown in ((self.viewer, False), (self.editor, True)):
            with self.subTest(user=user.username):
                AnalysesWithUser.user = user
                response = self.fetch(path)
                self.assertEqual(response.code, 200, response.body)
                body = json.loads(response.body)
                text = json.dumps(body)
                self.assertEqual('ana@example.com' in text, shown, text[:500])
                statistics = body['analyses'][0].get('statistics') or {}
                if not shown and statistics:
                    self.assertIn('email/count', statistics)
                    self.assertNotIn('email/value_counts', statistics)


class AnalysesWithUser(ApiPipelineBlockAnalysisHandler):
    """The handler as the server runs it, signed in as user (SignedInMixin sets it from the
    session there)."""
    user = None

    def prepare(self):
        self.request.current_user = self.user


class DatasetColumnTagsApiTest(Setup, DBTestCase):
    def setUp(self):
        super().setUp()
        self.make()
        for target in ('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION',
                       'mage_ai.api.policies.BasePolicy.REQUIRE_USER_AUTHENTICATION'):
            patcher = patch(target, True)
            patcher.start()
            self.addCleanup(patcher.stop)

    def call(self, user, **kwargs):
        import asyncio

        return asyncio.run(BaseOperation(user=user, **kwargs).execute())

    def test_the_detail_shows_tags_masking_and_suggestions(self):
        datasets.register(self.repo_path, dict(
            id='customers', pipeline=self.pipeline.uuid, block=self.block_uuid))
        response = self.call(self.viewer, action=OperationType.DETAIL, resource='datasets',
                             pk='customers')
        self.assertNotIn('error', response, response.get('error'))
        columns = {c['name']: c for c in response['dataset']['columns']}
        # Untagged now: email is suggested from its values, country is not.
        self.assertEqual(columns['email']['suggested'],
                         dict(tag='pii', reason='its name'))
        self.assertNotIn('suggested', columns['country'])
        self.assertFalse(columns['email']['masked'])

        tagged = self.call(self.editor, action=OperationType.CREATE, resource='datasets',
                           payload=dict(dataset=dict(
                               id='customers', pipeline=self.pipeline.uuid,
                               block=self.block_uuid, columns=dict(email=['pii']))))
        self.assertNotIn('error', tagged, tagged.get('error'))
        response = self.call(self.viewer, action=OperationType.DETAIL, resource='datasets',
                             pk='customers')
        columns = {c['name']: c for c in response['dataset']['columns']}
        self.assertEqual((columns['email']['tags'], columns['email']['masked']), (['pii'], True))
        self.assertNotIn('suggested', columns['email'])
        self.assertEqual(response['dataset']['column_tags'], dict(email=['pii']))
        self.assertEqual(response['dataset']['tag_definitions']['pii']['readers'], 'editor')
        listed = self.call(self.viewer, action=OperationType.LIST, resource='datasets')
        (found,) = [d for d in listed['datasets'] if d['id'] == 'customers']
        self.assertEqual(found['column_tags'], dict(email=['pii']))

        refused = self.call(self.editor, action=OperationType.CREATE, resource='datasets',
                            payload=dict(dataset=dict(
                                id='customers', pipeline=self.pipeline.uuid,
                                block=self.block_uuid, columns=dict(email=['secret']))))
        self.assertEqual(refused['error']['code'], 400)
        self.assertIn('unknown tags secret', refused['error']['message'])
        viewer = self.call(self.viewer, action=OperationType.CREATE, resource='datasets',
                           payload=dict(dataset=dict(
                               id='customers', pipeline=self.pipeline.uuid,
                               block=self.block_uuid, columns={})))
        self.assertEqual(viewer['error']['code'], 403)
