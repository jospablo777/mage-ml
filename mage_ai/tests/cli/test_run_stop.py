"""
Ctrl+C in `mage run`, and its output in a file. The first Ctrl+C had no effect on the blocks
left, the second one made MageML retry the block for minutes (F-17), and a redirected log
stayed empty until the end (F-16).
"""
import os
import signal
import sqlite3
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
from pathlib import Path

import yaml

BLOCKS = dict(
    first='''
        import subprocess, sys, time
        from pathlib import Path

        @custom
        def first(*args, **kwargs):
            child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'],
                                     start_new_session=True)
            Path('child').write_text(str(child.pid))
            print('the first block runs')
            for _ in range(kwargs['tenths']):
                time.sleep(0.1)
            child.kill()
            child.wait()
            Path('first_done').write_text('')
    ''',
    second='''
        from pathlib import Path

        @custom
        def second(*args, **kwargs):
            Path('second_ran').write_text('')
            if kwargs.get('flaky'):
                raise ValueError('not yet')
    ''',
)


@unittest.skipIf(os.name == 'nt', 'POSIX signals')
class RunStopTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        folder = tempfile.TemporaryDirectory()
        cls.addClassCleanup(folder.cleanup)
        cls.project = Path(folder.name) / 'proj'
        cls.database = Path(folder.name) / 'mage.db'
        cls.env = dict(
            os.environ, MAGE_DATA_DIR=str(Path(folder.name) / 'data'),
            MAGE_DATABASE_CONNECTION_URL=f'sqlite:///{cls.database}',
            DISABLE_USAGE_STATISTICS='1',
        )
        # The suite's settings: a test database in memory, and unbuffered output.
        for name in ('ENV', 'PYTHONUNBUFFERED'):
            cls.env.pop(name, None)
        cls.cli = [sys.executable, '-m', 'mage_ai.cli.python_cli']
        subprocess.run(cls.cli + ['init', str(cls.project)], env=cls.env, check=True,
                       capture_output=True)
        for name, code in BLOCKS.items():
            (cls.project / 'custom').mkdir(exist_ok=True)
            (cls.project / 'custom' / f'{name}.py').write_text(textwrap.dedent(code))
        pipeline = cls.project / 'pipelines' / 'two'
        pipeline.mkdir(parents=True)
        (pipeline / '__init__.py').write_text('')
        (pipeline / 'metadata.yaml').write_text(yaml.safe_dump(dict(
            name='two', uuid='two', type='python', blocks=[
                dict(name='first', uuid='first', type='custom', language='python',
                     upstream_blocks=[], downstream_blocks=['second']),
                dict(name='second', uuid='second', type='custom', language='python',
                     upstream_blocks=['first'], downstream_blocks=[],
                     retry_config=dict(retries=3, delay=30)),
            ],
        )))

    def setUp(self):
        for name in ('child', 'first_done', 'second_ran'):
            (self.project / name).unlink(missing_ok=True)

    def start(self, **variables):
        self.log = self.project / 'run.log'
        with open(self.log, 'w') as file:
            process = subprocess.Popen(
                self.cli + ['run', str(self.project), 'two',
                            *(a for k, v in variables.items() for a in ('--var', f'{k}={v}'))],
                env=self.env, stdout=file, stderr=subprocess.STDOUT)
        self.addCleanup(process.wait)
        self.addCleanup(process.kill)
        return process

    def wait_for(self, text, seconds=60):
        """Waits for the text in the log of a run that still runs."""
        deadline = time.monotonic() + seconds
        while text not in self.log.read_text():
            self.assertLess(time.monotonic(), deadline, self.log.read_text())
            time.sleep(0.05)

    def last_status(self):
        with sqlite3.connect(self.database) as connection:
            return connection.execute(
                'SELECT status FROM pipeline_run ORDER BY id DESC LIMIT 1').fetchone()[0].lower()

    def test_the_first_ctrl_c_ends_the_run_after_the_block_that_runs(self):
        process = self.start(tenths=15)
        # Read while the block runs: the log is written line by line.
        self.wait_for('the first block runs')
        process.send_signal(signal.SIGINT)
        self.assertEqual(process.wait(60), 130, self.log.read_text())
        text = self.log.read_text()
        self.assertIn('Stopping after first, which is running.', text)
        self.assertIn('Pipeline run stopped with Ctrl+C', text)
        self.assertTrue((self.project / 'first_done').exists())
        self.assertFalse((self.project / 'second_ran').exists())
        self.assertEqual(self.last_status(), 'cancelled')

    def test_the_second_ctrl_c_ends_it_now_with_what_it_started(self):
        process = self.start(tenths=600)
        self.wait_for('the first block runs')
        process.send_signal(signal.SIGINT)
        self.wait_for('Press Ctrl+C again')
        began = time.monotonic()
        process.send_signal(signal.SIGINT)
        self.assertEqual(process.wait(30), 130, self.log.read_text())
        self.assertLess(time.monotonic() - began, 10)
        child = int((self.project / 'child').read_text())
        with self.assertRaises(ProcessLookupError):
            os.kill(child, 0)
        self.assertEqual(self.last_status(), 'cancelled')

    def test_ctrl_c_ends_the_wait_of_a_retry(self):
        process = self.start(tenths=0, flaky='true')
        self.wait_for('Trying again in 30 s')
        process.send_signal(signal.SIGINT)
        self.assertEqual(process.wait(30), 1, self.log.read_text())
        self.assertIn('ValueError: not yet', self.log.read_text())
