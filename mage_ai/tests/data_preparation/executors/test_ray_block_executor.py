"""
Blocks on Ray (HEAVY_BLOCKS.md, stage 2), against a stand-in for Ray's dashboard that
speaks its Jobs REST API: the project packaged under its folder name and uploaded once,
the job submitted with the block's command, resources and environment, its log lines in
the block's log as they come, a failed job's message, a cancelled block run's job stopped,
and the settings Ray could not work with refused before anything is sent.
"""
import json
import os
import threading
import zipfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
from pathlib import Path
from unittest.mock import PropertyMock, patch

from mage_ai.data_preparation.executors.ray_block_executor import RayBlockExecutor
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.services.ray.jobs import RayError, RayJobs, memory_bytes, package
from mage_ai.tests.base_test import DBTestCase, TestCase


class FakeRay:
    """Ray's dashboard as far as the executor uses it."""

    def __init__(self, statuses, logs, message=None):
        self.statuses, self.logs, self.message = list(statuses), list(logs), message
        self.packages, self.jobs, self.stopped, self.puts = {}, {}, [], 0
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def answer(self, status, body=None):
                content = json.dumps(body or {}).encode()
                self.send_response(status)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(content)))
                self.end_headers()
                self.wfile.write(content)

            def do_GET(self):
                if self.path.startswith('/api/packages/'):
                    return self.answer(200 if self.path in fake.packages else 404)
                if self.path.endswith('/logs'):
                    text = fake.logs.pop(0) if len(fake.logs) > 1 else fake.logs[0]
                    return self.answer(200, dict(logs=text))
                status = fake.statuses.pop(0) if len(fake.statuses) > 1 else fake.statuses[0]
                return self.answer(200, dict(status=status, message=fake.message))

            def do_PUT(self):
                fake.puts += 1
                fake.packages[self.path] = self.rfile.read(int(self.headers['Content-Length']))
                self.answer(200)

            def do_POST(self):
                length = int(self.headers.get('Content-Length') or 0)
                body = json.loads(self.rfile.read(length) or b'{}')
                if self.path.endswith('/stop'):
                    fake.stopped.append(self.path)
                    return self.answer(200, dict(stopped=True))
                fake.jobs[body['submission_id']] = body
                self.answer(200, dict(submission_id=body['submission_id']))

        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.address = f'http://127.0.0.1:{self.server.server_address[1]}'

    def close(self):
        self.server.shutdown()


class PackageTest(TestCase):
    def test_the_project_is_zipped_under_its_name_the_same_way_every_time(self):
        project = Path(self.repo_path)
        (project / '.git').mkdir(exist_ok=True)
        (project / '.git' / 'HEAD').write_text('ref')
        (project / 'mage_data').mkdir(exist_ok=True)
        (project / 'mage_data' / 'big.parquet').write_bytes(b'x' * 10)
        (project / 'notes.txt').write_text('keep')
        data, digest = package(self.repo_path)
        again, same = package(self.repo_path)
        self.assertEqual((data, digest), (again, same))
        names = zipfile.ZipFile(BytesIO(data)).namelist()
        name = os.path.basename(self.repo_path)
        self.assertIn(f'{name}/notes.txt', names)
        self.assertIn('mage-ray-package.txt', names)
        self.assertFalse([n for n in names if '/.git/' in n or '/mage_data/' in n])
        self.assertEqual({n.split('/')[0] for n in names}, {name, 'mage-ray-package.txt'})

    def test_memory_sizes(self):
        self.assertEqual([memory_bytes('16Gi'), memory_bytes('512M'), memory_bytes(1024)],
                         [16 * 1024**3, 512 * 1000**2, 1024])
        with self.assertRaisesRegex(RayError, 'a size such as'):
            memory_bytes('lots')

    def test_a_package_ray_has_is_not_uploaded_again(self):
        ray = FakeRay(['SUCCEEDED'], [''])
        self.addCleanup(ray.close)
        jobs = RayJobs(ray.address)
        first = jobs.upload(b'zip', 'abc')
        second = jobs.upload(b'zip', 'abc')
        self.assertEqual((first, second, ray.puts), ('gcs://_ray_pkg_mage_abc.zip',) * 2 + (1,))
        with self.assertRaisesRegex(RayError, 'No Ray address'):
            RayJobs('')


LOAD = '''
@data_loader
def load(*args, **kwargs):
    return [1]
'''


class RayBlockExecutorTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        block = Block.create(f'{self.pipeline.uuid}_train', 'data_loader', self.repo_path,
                             pipeline=self.pipeline)
        Path(block.file_path).write_text(LOAD)
        self.pipeline = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)
        self.block_uuid = block.uuid
        patches = [
            patch.dict(os.environ, {'MAGE_DATABASE_CONNECTION_URL':
                                    'postgresql://mage:secret@db:5432/mage',
                                    'AWS_ACCESS_KEY_ID': 'AKIA'}),
            patch.object(Pipeline, 'remote_variables_dir', new_callable=PropertyMock,
                         return_value='s3://bucket/mage'),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

    def executor(self, ray, **config):
        self.pipeline.repo_config.ray_executor_config = dict(
            address=ray.address, poll_seconds=0.01, env=['AWS_ACCESS_KEY_ID'], **config)
        executor = RayBlockExecutor(self.pipeline, self.block_uuid)
        self.lines = []
        executor.logger = type('Lines', (), {
            'info': lambda _self, message, **kwargs: self.lines.append(message),
        })()
        return executor

    def test_the_block_runs_as_a_ray_job_and_its_lines_come_back(self):
        ray = FakeRay(['PENDING', 'RUNNING', 'RUNNING', 'SUCCEEDED'],
                      ['', 'loading\n', 'loading\nepoch 1\n', 'loading\nepoch 1\ndone\n'])
        self.addCleanup(ray.close)
        executor = self.executor(ray, resources=dict(cpu=8, memory='2Gi', gpu=1),
                                 runtime_env=dict(pip=['xgboost'], env_vars=dict(A='1')))

        executor._execute(block_run_id=7, pipeline_run_id=3)

        [job] = ray.jobs.values()
        project = os.path.basename(self.repo_path)
        self.assertEqual(job['entrypoint'], (
            f'mage run {project} {self.pipeline.uuid} --block-uuid {self.block_uuid} '
            '--executor-type local_python --block-run-id 7 --pipeline-run-id 3'))
        self.assertTrue(job['runtime_env']['working_dir'].startswith('gcs://_ray_pkg_mage_'))
        self.assertEqual(job['runtime_env']['pip'], ['xgboost'])
        self.assertEqual(job['runtime_env']['env_vars'], {
            'A': '1', 'MAGE_DATABASE_CONNECTION_URL': 'postgresql://mage:secret@db:5432/mage',
            'AWS_ACCESS_KEY_ID': 'AKIA'})
        self.assertEqual((job['entrypoint_num_cpus'], job['entrypoint_num_gpus'],
                          job['entrypoint_memory']), (8.0, 1.0, 2 * 1024**3))
        self.assertEqual(job['metadata']['block'], self.block_uuid)
        self.assertEqual([line for line in self.lines if not line.startswith('Ray job ')],
                         ['loading', 'epoch 1', 'done'])

    def test_a_failed_job_says_why(self):
        ray = FakeRay(['RUNNING', 'FAILED'], ['Traceback ...\nMemoryError\n'],
                      message='Job entrypoint command failed with exit code 1')
        self.addCleanup(ray.close)
        with self.assertRaisesRegex(RayError, 'failed: Job entrypoint command failed'):
            self.executor(ray)._execute(block_run_id=8)
        self.assertIn('MemoryError', self.lines)

    def test_a_cancelled_block_run_stops_its_ray_job(self):
        ray = FakeRay(['RUNNING'], [''])
        self.addCleanup(ray.close)
        executor = self.executor(ray)
        with patch('mage_ai.data_preparation.executors.ray_block_executor.time.sleep',
                   side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            executor._execute(block_run_id=9)
        [submission] = ray.jobs
        self.assertEqual(ray.stopped, [f'/api/jobs/{submission}/stop'])

    def test_what_ray_could_not_work_with_is_refused_before_anything_is_sent(self):
        ray = FakeRay(['SUCCEEDED'], [''])
        self.addCleanup(ray.close)
        with patch.dict(os.environ, {'MAGE_DATABASE_CONNECTION_URL': 'sqlite:///mage.db'}):
            with self.assertRaisesRegex(RayError, 'SQLite, which Ray workers cannot reach'):
                self.executor(ray)._execute(block_run_id=1)
        with patch.object(Pipeline, 'remote_variables_dir', new_callable=PropertyMock,
                          return_value=None), \
                patch.object(Block, 'downstream_blocks', new_callable=PropertyMock,
                             return_value=[object()]):
            with self.assertRaisesRegex(RayError, 'Ray workers share no folder'):
                self.executor(ray)._execute(block_run_id=1)
        with self.assertRaisesRegex(RayError, 'not every'):
            self.executor(ray, every='1m')._execute(block_run_id=1)
        self.assertEqual((ray.jobs, ray.puts), ({}, 0))


class RemoteLineTest(TestCase):
    def test_mage_log_lines_are_unwrapped_to_their_message(self):
        from mage_ai.data_preparation.executors.ray_block_executor import remote_line

        line = ('INFO:ray_train/train:{"block_uuid": "train", "level": "INFO", '
                '"message": "hello ray", "timestamp": 1.0}')
        self.assertEqual(remote_line(line), ('info', 'hello ray'))
        self.assertEqual(remote_line('ERROR:p/b:{"level": "ERROR", "message": "boom"}'),
                         ('error', 'boom'))
        for raw in ('Running entrypoint for job mage-1', 'INFO:x:{not json}', 'plain {"a": 1}'):
            self.assertEqual(remote_line(raw), ('info', raw))
