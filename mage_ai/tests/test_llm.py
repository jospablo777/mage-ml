"""
mage_ai.llm against the real gateway (`mage-service llm`) and a fake provider: the token,
the fallback to the next route, the run headers and the usage per run.
"""
import json
import os
import re
import subprocess
import tempfile
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import TestCase, mock

from mage_ai import llm, llm_gateway
from mage_ai.tests.pipeline_services.test_export import SERVICE_BINARY


class _Provider(BaseHTTPRequestHandler):
    """Answers 503 to the first request on the `busy` server, OpenAI's form otherwise."""

    def do_POST(self):  # noqa: N802 - http.server's name
        body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        self.server.seen.append((self.path, body))
        if self.server.busy:
            status, answer = 503, {'error': 'busy'}
        else:
            text = 'Wrote to ' + body['messages'][-1]['content'].split()[-1]
            status, answer = 200, {
                'id': 'c1', 'object': 'chat.completion', 'model': body['model'],
                'choices': [{'index': 0, 'finish_reason': 'stop',
                             'message': {'role': 'assistant', 'content': text}}],
                'usage': {'prompt_tokens': 1000, 'completion_tokens': 500,
                          'total_tokens': 1500},
            }
        data = json.dumps(answer).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass


def _provider(busy: bool) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer(('127.0.0.1', 0), _Provider)
    server.busy = busy
    server.seen = []
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


class LLMGatewayTest(TestCase):
    def setUp(self):
        if not SERVICE_BINARY.is_file():
            self.skipTest(f'no current engine build at {SERVICE_BINARY}')
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.dir = temporary.name
        self.busy, self.ready = _provider(True), _provider(False)
        self.addCleanup(self.busy.shutdown)
        self.addCleanup(self.ready.shutdown)
        config = os.path.join(self.dir, 'llm.json')
        with open(config, 'w') as f:
            json.dump({
                'routes': {'fast': [
                    {'provider': 'openai', 'model': 'small-a',
                     'base_url': f'http://127.0.0.1:{self.busy.server_port}'},
                    {'provider': 'openai', 'model': 'small-b',
                     'base_url': f'http://127.0.0.1:{self.ready.server_port}',
                     'price': {'input_per_million': 2.0, 'output_per_million': 8.0}},
                ]},
                'redact': ['email'],
            }, f)
        self.gateway = subprocess.Popen(
            [str(SERVICE_BINARY), 'llm', '--config', config, '--store', self.dir,
             '--listen', '127.0.0.1:0'],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            env=dict(os.environ, MAGE_LLM_TOKEN='secret'),
        )
        self.addCleanup(self.gateway.wait, 10)
        self.addCleanup(self.gateway.kill)
        deadline, url = time.monotonic() + 30, None
        while url is None and time.monotonic() < deadline:
            line = self.gateway.stdout.readline()
            if not line:
                break
            found = re.search(r'LLM gateway listening on (http://[\d.:]+)', line)
            url = found and found.group(1)
        self.assertIsNotNone(url, 'the gateway did not say where it listens')
        # Its later lines are read so a full pipe never blocks it.
        threading.Thread(target=self.gateway.stdout.read, daemon=True).start()
        self.url = url

    def test_a_call_falls_back_and_is_counted_for_its_run(self):
        context = dict(pipeline_uuid='orders', block_uuid='summarize', pipeline_run_id=7,
                       execution_partition='3/20261204T070000')
        with mock.patch.dict(os.environ, {'MAGE_LLM_URL': self.url, 'MAGE_LLM_TOKEN': 'secret'}):
            text = llm.chat([{'role': 'user', 'content': 'Write to ana@shop.io'}],
                            model='fast', context=context)
            # The provider only saw the placeholder; the block gets the address back.
            self.assertEqual(text, 'Wrote to ana@shop.io')
            self.assertEqual(self.ready.seen[0][1]['messages'][-1]['content'],
                             'Write to <EMAIL_1>')
            self.assertEqual(self.busy.seen[0][1]['model'], 'small-a')
            spent = llm.usage(run='3/20261204T070000')
            self.assertEqual(spent['calls'], 1)
            # 1000 in at $2 and 500 out at $8 a million.
            self.assertAlmostEqual(spent['cost_usd'], 0.006)
            self.assertEqual(list(spent['by_route']), ['openai:small-b'])
            self.assertEqual(llm.usage(pipeline='orders')['calls'], 1)
            self.assertEqual(llm.usage(run='7')['calls'], 0)
        # Counts per pipeline and route for Prometheus, without the token.
        with urllib.request.urlopen(f'{self.url}/metrics', timeout=10) as response:
            metrics = response.read().decode()
        self.assertIn('mage_llm_calls_total{pipeline="orders",route="openai:small-b",'
                      'status="ok"} 1', metrics)
        self.assertIn('mage_llm_calls_total{pipeline="orders",route="openai:small-a",'
                      'status="error 503"} 1', metrics)

    def test_a_long_context_past_two_megabytes_is_taken(self):
        with mock.patch.dict(os.environ, {'MAGE_LLM_URL': self.url, 'MAGE_LLM_TOKEN': 'secret'}):
            text = llm.chat([{'role': 'user', 'content': 'x' * 3_000_000 + ' end'}],
                            model='fast')
        self.assertEqual(text, 'Wrote to end')

    def test_without_the_token_or_a_known_model_it_says_why(self):
        with mock.patch.dict(os.environ, {'MAGE_LLM_URL': self.url, 'MAGE_LLM_TOKEN': 'wrong'}):
            with self.assertRaises(llm.LLMError) as refused:
                llm.chat([{'role': 'user', 'content': 'hi'}], model='fast')
            self.assertEqual(refused.exception.status, 401)
            self.assertIn('MAGE_LLM_TOKEN', str(refused.exception))
        with mock.patch.dict(os.environ, {'MAGE_LLM_URL': self.url, 'MAGE_LLM_TOKEN': 'secret'}):
            with self.assertRaises(llm.LLMError) as unknown:
                llm.chat([{'role': 'user', 'content': 'hi'}], model='nope')
            self.assertEqual(unknown.exception.status, 400)
            self.assertIn('fast', str(unknown.exception))
        self.assertEqual(self.ready.seen, [])


class LLMAnswerTest(TestCase):
    def test_an_answer_without_text_says_so(self):
        for answer in ({'choices': []}, {'choices': [{'message': {}}]}, {}):
            with mock.patch.object(llm, 'complete', return_value=answer):
                with self.assertRaises(llm.LLMError) as missing:
                    llm.chat([{'role': 'user', 'content': 'hi'}])
            self.assertEqual(missing.exception.status, 502)
            self.assertIn('no text', str(missing.exception))


class LLMWithoutGatewayTest(TestCase):
    def test_without_a_gateway_the_error_says_what_to_add(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop('MAGE_LLM_URL', None)
            with self.assertRaises(llm.LLMError) as missing:
                llm.chat([{'role': 'user', 'content': 'hi'}])
        self.assertIn('llm.yaml', str(missing.exception))


def _route(server, model):
    return (f'    - provider: openai\n      model: {model}\n'
            f'      base_url: http://127.0.0.1:{server.server_port}\n')


class LLMProjectGatewayTest(TestCase):
    """The gateway MageML starts for a project with llm.yaml (mage_ai.llm_gateway)."""

    def setUp(self):
        if not SERVICE_BINARY.is_file():
            self.skipTest(f'no current engine build at {SERVICE_BINARY}')
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.project = os.path.join(temporary.name, 'shop')
        os.makedirs(self.project)
        self.first, self.second = _provider(False), _provider(False)
        self.addCleanup(self.first.shutdown)
        self.addCleanup(self.second.shutdown)
        self.settings = os.path.join(self.project, 'llm.yaml')
        self._write('routes:\n  fast:\n' + _route(self.first, 'one'))
        environment = mock.patch.dict(os.environ, {
            'MAGE_ENGINE_PATH': str(SERVICE_BINARY),
            'MAGE_DATA_DIR': os.path.join(temporary.name, 'data'),
        })
        environment.start()
        self.addCleanup(environment.stop)
        for name in ('MAGE_LLM_URL', 'MAGE_LLM_TOKEN'):
            os.environ.pop(name, None)
        watch = mock.patch.object(llm_gateway, 'WATCH_SECONDS', 0.1)
        watch.start()
        self.addCleanup(watch.stop)
        self.addCleanup(self._stop_gateway)
        repo = mock.patch('mage_ai.settings.repo.get_repo_path', return_value=self.project)
        repo.start()
        self.addCleanup(repo.stop)

    def _write(self, text):
        with open(self.settings, 'w') as f:
            f.write(text)
        # A later mtime than the last write, on file systems with coarse times.
        later = time.time() + len(getattr(self, '_writes', [])) + 1
        self._writes = getattr(self, '_writes', []) + [later]
        os.utime(self.settings, (later, later))

    def _stop_gateway(self):
        gateway = llm_gateway._started.pop(self.project, None)
        if gateway is not None:
            gateway.stop()

    def _ask(self):
        return llm.chat([{'role': 'user', 'content': 'say hi'}], model='fast')

    def _until(self, check, seconds=20):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if check():
                return
            time.sleep(0.1)
        self.fail('the gateway did not get there in time')

    def test_the_first_call_starts_it_and_it_comes_back_after_a_crash(self):
        self.assertEqual(self._ask(), 'Wrote to hi')
        self.assertEqual(len(self.first.seen), 1)
        gateway = llm_gateway._started[self.project]
        self.assertTrue(os.environ['MAGE_LLM_URL'].endswith(str(gateway.port)))
        # Usage and the settings stay in the project's data folder, the settings for this
        # user alone.
        written = gateway.store / 'settings.json'
        self.assertEqual(os.stat(written).st_mode & 0o777, 0o600)
        crashed = gateway.process
        crashed.kill()
        self._until(lambda: gateway.process is not crashed and gateway.process.poll() is None)
        self.assertEqual(self._ask(), 'Wrote to hi')
        self.assertEqual(llm.usage()['calls'], 2)

    def test_a_wrong_change_keeps_the_running_settings_and_a_right_one_applies(self):
        self.assertEqual(self._ask(), 'Wrote to hi')
        gateway = llm_gateway._started[self.project]
        running = gateway.process
        self._write('routes:\n  fast:\n    - provider: gemini\n      model: x\n')
        self._until(lambda: gateway.process is not running and gateway.process.poll() is None)
        self.assertEqual(self._ask(), 'Wrote to hi')
        self.assertEqual(len(self.first.seen), 2)
        running = gateway.process
        self._write('routes:\n  fast:\n' + _route(self.second, 'two'))
        self._until(lambda: gateway.process is not running and gateway.process.poll() is None)
        self.assertEqual(self._ask(), 'Wrote to hi')
        self.assertEqual(self.second.seen[0][1]['model'], 'two')

    def test_without_llm_yaml_there_is_no_gateway(self):
        os.remove(self.settings)
        self.assertIsNone(llm_gateway.ensure_started())
        with self.assertRaises(llm.LLMError) as missing:
            self._ask()
        self.assertIn('llm.yaml', str(missing.exception))
