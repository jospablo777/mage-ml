"""
Delta Sharing of datasets (data_preparation/sharing.py, server/api/delta_sharing.py): a
registered dataset shared in shares.yaml and read with the protocol's own client from a
profile file; tagged columns left out unless the share includes them; tokens that read
their share only, revoked, expired or no longer listed; signed file URLs that expire and
cannot be altered; the protocol's answers for what is not served.
"""
import asyncio
import json
import os
import shutil
import tempfile
import textwrap
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import requests
from tornado.httpserver import HTTPServer
from tornado.web import Application

from mage_ai.data_preparation import datasets, sharing
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration.fusion_verify import run_in_process
from mage_ai.orchestration.triggers.api import trigger_pipeline
from mage_ai.server.api.delta_sharing import routes
from mage_ai.tests.base_test import DBTestCase

LOAD = '''
import pandas as pd


@data_loader
def load(*args, **kwargs):
    return pd.DataFrame({
        'customer': ['ana', 'bo', 'carla'],
        'email': ['ana@example.com', 'bo@example.com', 'carla@example.com'],
        'amount': [120, 80, 200],
        'day': pd.to_datetime(['2026-12-01', '2026-12-02', '2026-12-03'], utc=True),
    })
'''

SHARES = '''
shares:
  - name: partners
    tables:
      - dataset: customer_sales
        schema: sales
        name: customers
    recipients: [acme]
  - name: auditors
    tables:
      - dataset: customer_sales
        include_tagged: [email]
    recipients: [audit_firm]
'''


class Server:
    """The protocol's routes on a real port, in a thread: the client is synchronous."""

    def __init__(self):
        self.port = None
        self.loop = None
        ready = threading.Event()

        def serve():
            asyncio.set_event_loop(asyncio.new_event_loop())
            self.loop = asyncio.get_event_loop()
            server = HTTPServer(Application(routes()))
            server.listen(0, '127.0.0.1')
            self.port = next(iter(server._sockets.values())).getsockname()[1]
            ready.set()
            self.loop.run_forever()

        self.thread = threading.Thread(target=serve, daemon=True)
        self.thread.start()
        ready.wait(10)

    @property
    def endpoint(self):
        return f'http://127.0.0.1:{self.port}/delta-sharing'

    def stop(self):
        self.loop.call_soon_threadsafe(self.loop.stop)


class DeltaSharingTest(DBTestCase):
    def setUp(self):
        super().setUp()
        for path in (Path(self.repo_path, datasets.FILE), Path(self.repo_path, sharing.FILE)):
            self.addCleanup(path.unlink, missing_ok=True)
        self.addCleanup(shutil.rmtree, Path(self.repo_path, sharing.STATE_DIR), True)
        self.pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        block = Block.create(f'{self.pipeline.uuid}_load', 'data_loader', self.repo_path,
                             pipeline=self.pipeline)
        Path(block.file_path).write_text(textwrap.dedent(LOAD))
        self.pipeline = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)
        datasets.register(self.repo_path, dict(
            id='customer_sales', pipeline=self.pipeline.uuid, block=block.uuid,
            columns=dict(email=['pii'])))
        Path(self.repo_path, sharing.FILE).write_text(SHARES)
        self.run_once()
        self.server = Server()
        self.addCleanup(self.server.stop)
        self.folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.folder, True)

    def run_once(self):
        run = run_in_process(trigger_pipeline(self.pipeline.uuid, variables={}),
                             log=lambda _line: None)
        self.assertEqual(run.status, 'completed')
        return run

    def profile(self, share='partners', recipient='acme', **kwargs):
        profile = sharing.issue_token(self.repo_path, share, recipient,
                                      endpoint=self.server.endpoint, **kwargs)
        path = os.path.join(self.folder, f'{share}-{recipient}.share')
        Path(path).write_text(json.dumps(profile))
        return path, profile

    def call(self, method, path, token, **kwargs):
        headers = {'Authorization': f'Bearer {token}'} if token else {}
        return requests.request(method, f'{self.server.endpoint}{path}', headers=headers,
                                timeout=30, **kwargs)

    @unittest.skipUnless(__import__('importlib').util.find_spec('delta_sharing'),
                         'the delta-sharing client is not installed')
    def test_a_recipient_reads_the_table_with_the_delta_sharing_client(self):
        import delta_sharing

        path, _ = self.profile()
        client = delta_sharing.SharingClient(path)
        self.assertEqual([s.name for s in client.list_shares()], ['partners'])
        (table,) = client.list_all_tables()
        self.assertEqual((table.share, table.schema, table.name),
                         ('partners', 'sales', 'customers'))
        frame = delta_sharing.load_as_pandas(f'{path}#partners.sales.customers')
        # The email column is tagged pii: not in the share.
        self.assertEqual(sorted(frame.columns), ['amount', 'customer', 'day'])
        self.assertEqual(frame.sort_values('customer')['amount'].tolist(), [120, 80, 200])
        # limitHint is a hint the server passes over; the client cuts to the limit.
        self.assertEqual(len(delta_sharing.load_as_pandas(
            f'{path}#partners.sales.customers', limit=1)), 1)

        audit_path, _ = self.profile('auditors', 'audit_firm')
        audited = delta_sharing.load_as_pandas(f'{audit_path}#auditors.default.customer_sales')
        self.assertIn('ana@example.com', audited['email'].tolist())

    def test_the_protocol_answers(self):
        _path, profile = self.profile()
        token = profile['bearerToken']
        shares = self.call('GET', '/shares', token).json()
        self.assertEqual([s['name'] for s in shares['items']], ['partners'])
        self.assertEqual(self.call('GET', '/shares/partners', token).json()['share']['name'],
                         'partners')
        self.assertEqual(self.call('GET', '/shares/partners/schemas', token).json()['items'],
                         [dict(name='sales', share='partners')])
        tables = self.call('GET', '/shares/partners/schemas/sales/tables', token).json()
        self.assertEqual(tables['items'][0]['name'], 'customers')

        version = self.call('GET', '/shares/partners/schemas/sales/tables/customers/version',
                            token)
        self.assertEqual(version.status_code, 200)
        head = self.call('HEAD', '/shares/partners/schemas/sales/tables/customers', token)
        self.assertEqual(head.headers['Delta-Table-Version'],
                         version.headers['Delta-Table-Version'])

        metadata = self.call('GET', '/shares/partners/schemas/sales/tables/customers/metadata',
                             token)
        lines = [json.loads(line) for line in metadata.text.splitlines()]
        self.assertEqual(lines[0], dict(protocol=dict(minReaderVersion=1)))
        schema = json.loads(lines[1]['metaData']['schemaString'])
        types = {f['name']: f['type'] for f in schema['fields']}
        self.assertEqual(types, dict(customer='string', amount='long', day='timestamp'))
        self.assertEqual(metadata.headers['Content-Type'],
                         'application/x-ndjson; charset=utf-8')

        query = self.call('POST', '/shares/partners/schemas/sales/tables/customers/query',
                          token, json=dict(predicateHints=['amount > 100'], limitHint=10))
        action = [json.loads(line) for line in query.text.splitlines()][2]['file']
        self.assertEqual(json.loads(action['stats'])['numRecords'], 3)
        downloaded = requests.get(action['url'], timeout=30)
        self.assertEqual(downloaded.status_code, 200)
        self.assertEqual(len(downloaded.content), action['size'])
        ranged = requests.get(action['url'], headers={'Range': 'bytes=0-3'}, timeout=30)
        self.assertEqual((ranged.status_code, ranged.content), (206, b'PAR1'))
        tail = requests.get(action['url'], headers={'Range': 'bytes=-4'}, timeout=30)
        self.assertEqual(tail.content, b'PAR1')
        # Recipients read a copy without the tagged column.
        copy = Path(self.folder, 'copy.parquet')
        copy.write_bytes(downloaded.content)
        self.assertNotIn('email', pd.read_parquet(copy).columns)

    def test_refusals(self):
        _path, profile = self.profile()
        token = profile['bearerToken']
        missing = self.call('GET', '/shares', None)
        self.assertEqual((missing.status_code, missing.json()['errorCode']),
                         (401, 'UNAUTHENTICATED'))
        self.assertEqual(self.call('GET', '/shares', 'made-up').status_code, 401)
        # Another share answers as a missing one.
        other = self.call('GET', '/shares/auditors/all-tables', token)
        self.assertEqual((other.status_code, other.json()['errorCode']),
                         (404, 'RESOURCE_DOES_NOT_EXIST'))
        self.assertEqual(self.call('GET', '/shares/partners/schemas/nope/tables',
                                   token).status_code, 404)
        self.assertEqual(self.call(
            'GET', '/shares/partners/schemas/sales/tables/nope/metadata', token).status_code,
            404)
        query = '/shares/partners/schemas/sales/tables/customers/query'
        # The version is the publishing block run's id: 1 when this test made the first block
        # run of its database, so a version 1 was the latest and passed (L-145).
        latest = int(self.call('GET', '/shares/partners/schemas/sales/tables/customers/metadata',
                               token).headers['Delta-Table-Version'])
        for body, message in ((dict(version=latest + 1), 'only the latest version'),
                              (dict(startingVersion=1), 'only the latest version'),
                              (dict(limitHint='ten'), 'limitHint')):
            with self.subTest(body=body):
                answer = self.call('POST', query, token, json=body)
                self.assertEqual(answer.status_code, 400)
                self.assertIn(message, answer.json()['message'])
        self.assertEqual(self.call('POST', query, token, data='{not json').status_code, 400)
        no_files = [json.loads(line) for line in
                    self.call('POST', query, token, json=dict(limitHint=0)).text.splitlines()]
        self.assertEqual(len(no_files), 2)

        action = [json.loads(line) for line in
                  self.call('POST', query, token, json={}).text.splitlines()][2]['file']
        body, signature = action['url'].rsplit('/', 1)[1].split('.')
        altered = sharing._b64(json.dumps(dict(
            json.loads(sharing._unb64(body)), path='/etc/passwd')).encode())
        tampered = requests.get(f'{self.server.endpoint}/files/{altered}.{signature}',
                                timeout=30)
        self.assertEqual(tampered.status_code, 403)
        with patch.object(sharing.time, 'time', return_value=time.time() + 7200):
            self.assertEqual(requests.get(action['url'], timeout=30).status_code, 403)

        self.assertEqual(sharing.revoke(self.repo_path, 'partners', 'acme'), 1)
        self.assertEqual(self.call('GET', '/shares', token).status_code, 401)

    def test_tokens_expire_and_follow_shares_yaml(self):
        _path, profile = self.profile()
        token = profile['bearerToken']
        self.assertEqual(self.call('GET', '/shares', token).status_code, 200)
        # A recipient no longer listed reads nothing.
        Path(self.repo_path, sharing.FILE).write_text(SHARES.replace('[acme]', '[]'))
        self.assertEqual(self.call('GET', '/shares', token).status_code, 401)
        Path(self.repo_path, sharing.FILE).write_text(SHARES)
        future = sharing._now() + __import__('datetime').timedelta(days=400)
        with patch.object(sharing, '_now', return_value=future):
            self.assertEqual(self.call('GET', '/shares', token).status_code, 401)
        with self.assertRaisesRegex(sharing.SharingError, 'not a recipient'):
            sharing.issue_token(self.repo_path, 'partners', 'globex')
        tokens = json.loads(Path(self.repo_path, sharing.STATE_DIR, 'tokens.json').read_text())
        self.assertNotIn(token, json.dumps(tokens))
        self.assertEqual(oct(os.stat(Path(self.repo_path, sharing.STATE_DIR,
                                          'tokens.json')).st_mode & 0o777), '0o600')

    def test_a_new_run_is_a_new_version_and_its_copy_replaces_the_old(self):
        _path, profile = self.profile()
        token = profile['bearerToken']
        path = '/shares/partners/schemas/sales/tables/customers/version'
        first = int(self.call('GET', path, token).headers['Delta-Table-Version'])
        self.call('POST', '/shares/partners/schemas/sales/tables/customers/query', token,
                  json={})
        self.run_once()
        second = int(self.call('GET', path, token).headers['Delta-Table-Version'])
        self.assertGreater(second, first)
        self.call('POST', '/shares/partners/schemas/sales/tables/customers/query', token,
                  json={})
        copies = list(Path(self.repo_path, sharing.STATE_DIR, 'files').glob('*.parquet'))
        self.assertEqual(len(copies), 1)
        self.assertIn(f'-{second}-', copies[0].name)

    def test_shares_yaml_is_checked(self):
        cases = [
            ('shares: {}', 'shares is a list'),
            ('shares: [{tables: []}]', 'needs a name'),
            ('shares: [{name: a}, {name: a}]', 'there twice'),
            ('shares: [{name: a, tables: [{schema: s}]}]', 'names its dataset'),
            ('shares: [{name: a, tables: [{dataset: d, name: "x y"}]}]', 'letters, digits'),
            ('shares: [{name: a, recipients: acme}]', 'recipients is a list'),
            ('shares: [', 'not valid YAML'),
        ]
        for text, message in cases:
            with self.subTest(text=text):
                Path(self.repo_path, sharing.FILE).write_text(text)
                with self.assertRaisesRegex(sharing.SharingError, message):
                    sharing.load(self.repo_path)

    def test_the_cli(self):
        from typer.testing import CliRunner

        import mage_ai.cli.shares  # noqa: F401 (patched below)
        from mage_ai.cli.main import app

        runner = CliRunner()
        with patch('mage_ai.cli.shares._project', return_value=self.repo_path):
            listed = runner.invoke(app, ['shares', self.repo_path])
            self.assertEqual(listed.exit_code, 0, listed.output)
            self.assertIn('sales.customers  dataset customer_sales  version', listed.output)
            self.assertIn('recipient acme: no token', listed.output)
            out = os.path.join(self.folder, 'acme.share')
            made = runner.invoke(app, ['shares', self.repo_path, 'token', 'partners', 'acme',
                                       '--days', '30', '--output', out,
                                       '--endpoint', self.server.endpoint])
            self.assertEqual(made.exit_code, 0, made.output)
            profile = json.loads(Path(out).read_text())
            self.assertEqual(profile['endpoint'], self.server.endpoint)
            self.assertNotIn(profile['bearerToken'], made.output)
            self.assertIn('recipient acme: 1 token(s)', runner.invoke(
                app, ['shares', self.repo_path]).output)
            refused = runner.invoke(app, ['shares', self.repo_path, 'token', 'partners',
                                          'nobody'])
            self.assertEqual(refused.exit_code, 1)
            revoked = runner.invoke(app, ['shares', self.repo_path, 'revoke', 'partners',
                                          'acme'])
            self.assertIn('Revoked 1 token(s)', revoked.output)
            self.assertEqual(runner.invoke(app, ['shares', self.repo_path, 'token']).exit_code,
                             2)


    def test_a_datasets_detail_lists_its_shares(self):
        from mage_ai.api.operations.base import BaseOperation
        from mage_ai.api.operations.constants import OperationType
        from mage_ai.orchestration.db.models.oauth import User

        detail = asyncio.run(BaseOperation(
            action=OperationType.DETAIL, resource='datasets', pk='customer_sales',
            user=User(_owner=True)).execute())
        self.assertNotIn('error', detail, detail.get('error'))
        self.assertEqual(detail['dataset']['shares'], [
            dict(share='partners', schema='sales', table='customers', recipients=['acme'],
                 include_tagged=[]),
            dict(share='auditors', schema='default', table='customer_sales',
                 recipients=['audit_firm'], include_tagged=['email']),
        ])

    def test_tokens_made_at_once_are_all_kept(self):
        made = []
        threads = [threading.Thread(target=lambda: made.append(sharing.issue_token(
            self.repo_path, 'partners', 'acme', endpoint=self.server.endpoint)))
            for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        for profile in made:
            self.assertEqual(self.call('GET', '/shares', profile['bearerToken']).status_code,
                             200)
        self.assertEqual(sharing.revoke(self.repo_path, 'partners', 'acme'), 8)
