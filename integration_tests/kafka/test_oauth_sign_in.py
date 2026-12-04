"""
Kafka SASL OAUTHBEARER on the engine: a source and a sink with MageML's OAuth settings
(oauth_token_url, oauth_client_id, oauth_client_secret, oauth_scope) sign in to the broker's
OAUTHBEARER listener with tokens from an OAuth client credentials grant, as MageML's Kafka
source and sink do. The token endpoint is this test's: it checks the grant and issues the
unsecured tokens the compose broker accepts.
"""
import base64
import json
import os
import subprocess
import sys
import textwrap
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs

import pytest

from integration_tests.exported_services import stream_service_binary
from integration_tests.kafka.test_exported_stream import consume, produce
from integration_tests.kafka.test_stream_conformance import (  # noqa: F401 (fixture)
    out_consumer,
    topics,
)
from integration_tests.kafka.test_trigger_run import RUN

CLIENT_ID = 'mage-stream'
CLIENT_SECRET = 'token s3cret'


def _segment(value: dict) -> str:
    return base64.urlsafe_b64encode(json.dumps(value).encode()).rstrip(b'=').decode()


class TokenEndpoint(BaseHTTPRequestHandler):
    grants = []

    def do_POST(self):  # noqa: N802 - http.server's name
        body = self.rfile.read(int(self.headers['Content-Length'])).decode()
        grant = {k: v[0] for k, v in parse_qs(body).items()}
        TokenEndpoint.grants.append(grant)
        if grant.get('client_secret') != CLIENT_SECRET:
            self.send_response(401)
            self.end_headers()
            return
        now = int(time.time())
        token = '.'.join([_segment({'alg': 'none'}),
                          _segment({'sub': grant['client_id'], 'iat': now, 'exp': now + 600,
                                    'scope': grant.get('scope', '')}), ''])
        answer = json.dumps({'access_token': token, 'token_type': 'Bearer',
                             'expires_in': 600}).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(answer)))
        self.end_headers()
        self.wfile.write(answer)

    def log_message(self, *args):
        pass


@pytest.fixture
def token_url():
    TokenEndpoint.grants = []
    server = ThreadingHTTPServer(('127.0.0.1', 0), TokenEndpoint)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f'http://127.0.0.1:{server.server_address[1]}/token'
    server.shutdown()


@pytest.fixture
def oauth_bootstrap():
    server = os.getenv('MAGE_TEST_KAFKA_OAUTH_BOOTSTRAP')
    if not server:
        pytest.skip('Kafka OAUTHBEARER is not configured: MAGE_TEST_KAFKA_OAUTH_BOOTSTRAP unset')
    return server


def test_a_stream_signs_in_with_oauth_tokens(
    mage_project, kafka_bootstrap, oauth_bootstrap, token_url, topics, tmp_path,  # noqa: F811
):
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    suffix = uuid.uuid4().hex[:8]
    pipeline = Pipeline.create(f'oauth_{suffix}', pipeline_type=PipelineType.STREAMING,
                               repo_path=mage_project)
    sasl = textwrap.indent(textwrap.dedent(f'''
        security_protocol: SASL_PLAINTEXT
        sasl_config:
          mechanism: OAUTHBEARER
          oauth_token_url: {token_url}
          oauth_client_id: {CLIENT_ID}
          oauth_client_secret: "{{{{ env_var('KAFKA_OAUTH_SECRET') }}}}"
          oauth_scope: kafka
    '''), '        ')

    def add(name, kind, code, upstream=()):
        block = Block.create(f'oauth_{suffix}_{name}', kind, mage_project, language='yaml')
        Path(block.file_path).write_text(textwrap.dedent(code))
        pipeline.add_block(block, upstream_block_uuids=[b.uuid for b in upstream])
        return block

    source = add('source', 'data_loader', f'''
        connector_type: kafka
        bootstrap_server: {oauth_bootstrap}
        topic: {topics[0]}
        consumer_group: g_{suffix}
        auto_offset_reset: earliest
        batch_size: 100
        timeout_ms: 200
''' + sasl)
    add('sink', 'data_exporter', f'''
        connector_type: kafka
        bootstrap_server: {oauth_bootstrap}
        topic: {topics[1]}
''' + sasl, [source])
    log_path = tmp_path / 'run.log'
    run = None
    try:
        produce(kafka_bootstrap, topics[0], range(100))
        with open(log_path, 'w') as log:
            run = subprocess.Popen(
                [sys.executable, '-c', RUN, pipeline.uuid, mage_project],
                cwd=mage_project, stdout=log, stderr=subprocess.STDOUT,
                env=dict(os.environ, KAFKA_OAUTH_SECRET=CLIENT_SECRET,
                         MAGE_ENGINE_PATH=str(stream_service_binary()),
                         MAGE_STREAM_RUNTIME='engine'),
            )
        out = consume(out_consumer(kafka_bootstrap, topics[1]), 100, timeout=180)
        log_text = log_path.read_text()
        assert sorted(m['id'] for m in out) == list(range(100)), log_text[-3000:]
        assert 'runs on the engine' in log_text, log_text[-3000:]
        # MageML's grant: credentials and scope in the form. The source's and the sink's
        # clients share a token: one grant for the run (more only when it nears its end).
        assert TokenEndpoint.grants, 'the engine asked for no token'
        assert TokenEndpoint.grants[0] == dict(grant_type='client_credentials',
                                               client_id=CLIENT_ID,
                                               client_secret=CLIENT_SECRET, scope='kafka')
        assert len(TokenEndpoint.grants) <= 2, TokenEndpoint.grants
    finally:
        if run and run.poll() is None:
            run.kill()
            run.wait()
        pipeline.delete()


def test_the_check_signs_in_and_says_when_the_grant_is_refused(
    mage_project, kafka_bootstrap, oauth_bootstrap, token_url, topics, monkeypatch,  # noqa: F811
):
    """The editor's Check connection (the engine's check) signs in the same way; a refused
    grant fails it with the token endpoint's answer."""
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.streaming import dev_run

    monkeypatch.setenv('MAGE_ENGINE_PATH', str(stream_service_binary()))
    produce(kafka_bootstrap, topics[0], range(3))
    checked = {}
    for secret in (CLIENT_SECRET, 'wrong'):
        pipeline = Pipeline.create(f'oauth_check_{uuid.uuid4().hex[:8]}',
                                   pipeline_type=PipelineType.STREAMING, repo_path=mage_project)
        block = Block.create(f'{pipeline.uuid}_source', 'data_loader', mage_project,
                             language='yaml', pipeline=pipeline)
        Path(block.file_path).write_text(textwrap.dedent(f'''
            connector_type: kafka
            bootstrap_server: {oauth_bootstrap}
            topic: {topics[0]}
            consumer_group: g_{uuid.uuid4().hex[:8]}
            security_protocol: SASL_PLAINTEXT
            sasl_config:
              mechanism: OAUTHBEARER
              oauth_token_url: {token_url}
              oauth_client_id: {CLIENT_ID}
              oauth_client_secret: "{{{{ env_var('KAFKA_OAUTH_SECRET') }}}}"
        '''))
        pipeline.add_block(block)
        sink = Block.create(f'{pipeline.uuid}_sink', 'data_exporter', mage_project,
                            language='yaml', pipeline=pipeline)
        Path(sink.file_path).write_text('connector_type: dummy\n')
        pipeline.add_block(sink, upstream_block_uuids=[block.uuid])
        monkeypatch.setenv('KAFKA_OAUTH_SECRET', secret)
        try:
            checks = dev_run.check_connections(mage_project, pipeline.uuid,
                                               user='ada')['checks']
            [checked[secret]] = [c for c in checks if c['role'] == 'source']
        finally:
            pipeline.delete()

    signed_in = checked[CLIENT_SECRET]
    facts = {f['label']: f['value'] for f in signed_in['facts']}
    assert facts[f'{topics[0]}: messages kept'] == '3', signed_in
    refused = checked['wrong']
    assert refused['result'] == 'failed', refused
    assert 'Failed to fetch OAuth token' in json.dumps(refused), refused
    assert '401' in json.dumps(refused), refused
