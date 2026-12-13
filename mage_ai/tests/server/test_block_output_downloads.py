"""
A block output's CSV download (GET /api/pipelines/<p>/block_outputs/<b>/downloads): a
signed-in user with no access to the pipeline downloaded it, and refusals were 500s.
"""
import json
from unittest.mock import patch

from tornado.testing import AsyncHTTPTestCase
from tornado.web import Application

from mage_ai.authentication.oauth2 import encode_token, generate_access_token
from mage_ai.orchestration.db.models.oauth import Oauth2Application, Role
from mage_ai.server.api.downloads import ApiDownloadHandler
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.factory import create_pipeline_with_blocks, create_user


class BlockOutputDownloadTest(AsyncHTTPTestCase, DBTestCase):
    def setUp(self):
        DBTestCase.setUp(self)
        AsyncHTTPTestCase.setUp(self)
        for target in ('mage_ai.server.api.downloads.REQUIRE_USER_AUTHENTICATION',
                       'mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION'):
            patcher = patch(target, True)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.client = Oauth2Application.query_client('downloads') or \
            Oauth2Application.create(client_id='downloads', name='downloads')
        self.pipeline = create_pipeline_with_blocks(self.faker.unique.name(), self.repo_path)
        self.block = list(self.pipeline.blocks_by_uuid)[0]

    def get_app(self):
        return Application([(
            r'/api/pipelines/(?P<pipeline_uuid>\w+)/block_outputs/'
            r'(?P<block_uuid>[\w\-\%2f\.(/.*)?]+)/downloads',
            ApiDownloadHandler,
        )])

    def download(self, user=None):
        query = ''
        if user is not None:
            token = generate_access_token(user, self.client)
            query = f'?api_key=downloads&token={token.token}'
        return self.fetch(
            f'/api/pipelines/{self.pipeline.uuid}/block_outputs/{self.block}/downloads{query}',
        )

    def test_only_users_who_may_read_the_pipeline_download(self):
        Role.create_default_roles()
        nobody = create_user()
        viewer = create_user(roles_new=[Role.get_role('Viewer')])

        with patch('mage_ai.server.api.downloads.get_repo_path', return_value=self.repo_path):
            unsigned = self.download()
            refused = self.download(nobody)
            allowed = self.download(viewer)

        self.assertEqual(unsigned.code, 401)
        self.assertEqual(refused.code, 403)
        self.assertEqual(json.loads(refused.body)['error']['code'], 403)
        self.assertEqual(allowed.code, 200, allowed.body)

    def get(self, query='', headers=None, block=None, pipeline=None):
        return self.fetch(
            f'/api/pipelines/{pipeline or self.pipeline.uuid}/block_outputs/'
            f'{block or self.block}/downloads{query}', headers=headers or {},
        )

    def viewer(self):
        Role.create_default_roles()
        return create_user(roles_new=[Role.get_role('Viewer')])

    def test_an_expired_token_or_another_application_s_key_is_refused(self):
        """Mutation testing (Linux campaign): "valid or a token" downloaded with an expired
        token, and a key of no application passed as signed in; no test sent either."""
        viewer = self.viewer()
        expired = generate_access_token(viewer, self.client, duration=-60)
        valid = generate_access_token(viewer, self.client)
        with patch('mage_ai.server.api.downloads.get_repo_path', return_value=self.repo_path):
            for query in (f'?api_key=downloads&token={expired.token}',
                          f'?api_key=no_such_application&token={valid.token}'):
                with self.subTest(query=query.split('&')[0]):
                    response = self.get(query)
                    self.assertEqual(response.code, 401, response.body)

    def test_the_session_cookie_signs_the_download_in(self):
        """The pages cannot read the HttpOnly cookie to send its token: they send the cookie,
        with the frontend's key or without it."""
        from mage_ai.settings import OAUTH2_APPLICATION_CLIENT_ID

        frontend = Oauth2Application.query_client(OAUTH2_APPLICATION_CLIENT_ID) or \
            Oauth2Application.create(client_id=OAUTH2_APPLICATION_CLIENT_ID, name='frontend')
        token = generate_access_token(self.viewer(), frontend)
        cookie = {'Cookie': f'oauth_token={encode_token(token.token, token.expires)}'}
        with patch('mage_ai.server.api.downloads.get_repo_path', return_value=self.repo_path):
            for query in ('', f'?api_key={OAUTH2_APPLICATION_CLIENT_ID}'):
                with self.subTest(query=query):
                    response = self.get(query, headers=cookie)
                    self.assertEqual(response.code, 200, response.body)

    def test_a_pipeline_block_or_run_that_is_not_there_is_a_404(self):
        """A missing pipeline or block, or a run id that is not a number, answered 500 with
        the traceback (Linux campaign); sign-in is off here, as the check comes after it."""
        from mage_ai.tests.factory import create_pipeline_run_with_schedule

        another = create_pipeline_with_blocks(self.faker.unique.name(), self.repo_path)
        other = create_pipeline_run_with_schedule(pipeline_uuid=another.uuid)
        with patch('mage_ai.server.api.downloads.REQUIRE_USER_AUTHENTICATION', False), \
                patch('mage_ai.server.api.downloads.get_repo_path', return_value=self.repo_path):
            for kwargs, query in (
                (dict(pipeline='no_such_pipeline'), ''),
                (dict(block='no_such_block'), ''),
                ({}, '?pipeline_run_id=abc'),
                ({}, '?pipeline_run_id=987654'),
                # A run of another pipeline has no outputs of this one.
                ({}, f'?pipeline_run_id={other.id}'),
            ):
                with self.subTest(kwargs=kwargs, query=query):
                    response = self.get(query, **kwargs)
                    self.assertEqual(response.code, 404, response.body)
                    self.assertNotIn(b'Traceback', response.body)


class FullDownloadTest(AsyncHTTPTestCase, DBTestCase):
    """
    The CSV download has every row of the output: the analysis and the previews show a
    sample (DATAFRAME_SAMPLE_COUNT, 1,000 rows), and a download asking for a sample passed
    the tests, whose outputs had 3 rows (mutation testing, Linux campaign).
    """

    def get_app(self):
        return Application([(
            r'/api/pipelines/(?P<pipeline_uuid>\w+)/block_outputs/'
            r'(?P<block_uuid>[\w\-\%2f\.(/.*)?]+)/downloads',
            ApiDownloadHandler,
        )])

    def test_every_row_of_an_output_past_the_sample(self):
        import textwrap
        from pathlib import Path

        from mage_ai.data_preparation.models.block import Block
        from mage_ai.data_preparation.models.constants import DATAFRAME_SAMPLE_COUNT
        from mage_ai.data_preparation.models.pipeline import Pipeline
        from mage_ai.orchestration.fusion_verify import run_in_process
        from mage_ai.orchestration.triggers.api import trigger_pipeline

        rows = DATAFRAME_SAMPLE_COUNT + 500
        pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        block = Block.create(f'{pipeline.uuid}_load', 'data_loader', self.repo_path,
                             pipeline=pipeline)
        Path(block.file_path).write_text(textwrap.dedent(f'''
            import pandas as pd


            @data_loader
            def load(*args, **kwargs):
                return pd.DataFrame({{'id': range({rows})}})
        '''))
        run = run_in_process(trigger_pipeline(pipeline.uuid, variables={}),
                             log=lambda _line: None)
        self.assertEqual(run.status, 'completed')
        with patch('mage_ai.server.api.downloads.REQUIRE_USER_AUTHENTICATION', False), \
                patch('mage_ai.server.api.downloads.get_repo_path', return_value=self.repo_path):
            response = self.fetch(
                f'/api/pipelines/{pipeline.uuid}/block_outputs/{block.uuid}/downloads'
                f'?pipeline_run_id={run.id}',
            )
        self.assertEqual(response.code, 200, response.body[:500])
        lines = response.body.decode().splitlines()
        self.assertEqual(lines[0], 'id')
        self.assertEqual(len(lines), rows + 1)
