"""
docs-unreleased/guides/pipelines/summarize-reviews-with-an-llm.mdx as written: the page's
llm.yaml (its two routes pointed at fake providers, the local one down), its blocks run in a
run's partition, and the usage it shows, from the real gateway (`mage-service llm`).
"""
import ast
import json
import os
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from mage_ai import llm, llm_gateway
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.tests.base_test import DBTestCase
from mage_ai.tests.pipeline_services.test_export import SERVICE_BINARY

PAGE = (Path(__file__).resolve().parents[2] / 'docs-unreleased' / 'guides' / 'pipelines'
        / 'summarize-reviews-with-an-llm.mdx')
LOCAL = 'http://localhost:11434/v1'
HOSTED = 'https://api.openai.com/v1'


def page_blocks(text):
    return {name: code + '\n' for name, code in
            re.findall(r'```(?:yaml|python) ([\w.]+)\n(.*?)\n```', text, re.DOTALL)}


class _Provider(BaseHTTPRequestHandler):
    """The local model is down (503); the hosted one answers with the review's last five
    words, 54 tokens in and 9 out."""

    def do_POST(self):  # noqa: N802 - http.server's name
        body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        self.server.seen.append(({k.lower(): v for k, v in self.headers.items()}, body))
        if self.server.down:
            status, answer = 503, {'error': 'loading model'}
        else:
            words = body['messages'][-1]['content'].rstrip('.').split()[-5:]
            status, answer = 200, {
                'choices': [{'index': 0, 'finish_reason': 'stop',
                             'message': {'role': 'assistant', 'content': ' '.join(words)}}],
                'usage': {'prompt_tokens': 54, 'completion_tokens': 9},
            }
        data = json.dumps(answer).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass


def _provider(down):
    server = ThreadingHTTPServer(('127.0.0.1', 0), _Provider)
    server.down, server.seen = down, []
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


class LLMTutorialTest(DBTestCase):
    def setUp(self):
        super().setUp()
        if not SERVICE_BINARY.is_file():
            self.skipTest(f'no current engine build at {SERVICE_BINARY}')
        self.text = PAGE.read_text()
        self.code = page_blocks(self.text)
        self.assertEqual(set(self.code),
                         {'llm.yaml', 'load_reviews.py', 'summarize_reviews.py'})
        self.local, self.hosted = _provider(True), _provider(False)
        self.addCleanup(self.local.shutdown)
        self.addCleanup(self.hosted.shutdown)
        settings = self.code['llm.yaml']
        self.assertIn(LOCAL, settings)
        self.assertIn(HOSTED, settings)
        path = Path(self.repo_path) / 'llm.yaml'
        path.write_text(settings
                        .replace(LOCAL, f'http://127.0.0.1:{self.local.server_port}')
                        .replace(HOSTED, f'http://127.0.0.1:{self.hosted.server_port}'))
        self.addCleanup(path.unlink)
        environment = mock.patch.dict(os.environ, {
            'MAGE_ENGINE_PATH': str(SERVICE_BINARY), 'OPENAI_API_KEY': 'sk-test',
        })
        environment.start()
        self.addCleanup(environment.stop)
        for name in ('MAGE_LLM_URL', 'MAGE_LLM_TOKEN'):
            os.environ.pop(name, None)
        self.addCleanup(self._stop_gateway)

        self.name = f'reviews_{self.faker.unique.random_int()}'
        pipeline = Pipeline.create(self.name, repo_path=self.repo_path)
        self.load = Block.create('load_reviews', 'data_loader', self.repo_path,
                                 pipeline=pipeline)
        Path(self.load.file_path).write_text(self.code['load_reviews.py'])
        self.summarize = Block.create('summarize_reviews', 'transformer', self.repo_path,
                                      pipeline=pipeline, upstream_block_uuids=['load_reviews'])
        Path(self.summarize.file_path).write_text(self.code['summarize_reviews.py'])
        self.pipeline = Pipeline.get(self.name, repo_path=self.repo_path)

    def _stop_gateway(self):
        gateway = llm_gateway._started.pop(self.repo_path, None)
        if gateway is not None:
            gateway.stop()

    def run_pipeline(self, partition):
        for uuid in ('load_reviews', 'summarize_reviews'):
            self.pipeline.get_block(uuid).execute_sync(
                execution_partition=partition, global_vars=dict(execution_partition=partition),
            )
        return self.pipeline.get_block('summarize_reviews').get_variable_object(
            'summarize_reviews', 'output_0', partition=partition,
        ).read_data()

    def test_the_pipeline_summarizes_on_the_hosted_route_and_shows_its_cost(self):
        reviews = self.run_pipeline('tutorial/1')

        self.assertEqual(list(reviews['review_id']), [1, 2, 3])
        # The block got the email back; no provider saw it.
        self.assertEqual(reviews['summary'][1], 'at ana@shop.io for the photos')
        sent = [body['messages'][-1]['content'] for _, body in self.hosted.seen]
        self.assertEqual(
            sent[1], 'The strap broke after a week. Write to me at <EMAIL_1> for the photos.')
        everything_sent = json.dumps([b for _, b in self.local.seen + self.hosted.seen])
        self.assertNotIn('ana@shop.io', everything_sent)
        # The local route was asked first each time; the hosted one with its key.
        self.assertEqual(len(self.local.seen), 3)
        self.assertEqual(self.hosted.seen[0][0]['authorization'], 'Bearer sk-test')

        shown = re.search(r'usage\(pipeline=\'reviews\'\)\n```\n\n[^`]*```text\n(.*?)\n```',
                          self.text, re.DOTALL).group(1)
        expected = ast.literal_eval(shown.replace("{...}", "None"))
        spent = llm.usage(pipeline=self.name)
        for key in ('calls', 'cached', 'prompt_tokens', 'completion_tokens'):
            self.assertEqual(spent[key], expected[key], key)
        self.assertAlmostEqual(spent['cost_usd'], expected['cost_usd'])
        self.assertEqual(list(spent['by_route']), list(expected['by_route']))
        self.assertEqual(llm.usage(run='tutorial/1')['calls'], 3)
        # The run page reads the same records without the gateway.
        recorded = llm_gateway.recorded_usage(self.repo_path, 'tutorial/1')
        self.assertEqual((recorded['calls'], recorded['prompt_tokens']), (3, 162))
        self.assertEqual(list(recorded['by_block']), ['summarize_reviews'])

        # Temperature 0: the second run is answered from the cache, at no cost.
        self.run_pipeline('tutorial/2')
        self.assertEqual(len(self.hosted.seen), 3)
        again = llm.usage(run='tutorial/2')
        self.assertEqual((again['calls'], again['cached'], again['cost_usd']), (3, 3, 0))
