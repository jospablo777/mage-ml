"""
docs/guides/blocks/contracts-quarantine.mdx as written: the page's contract and blocks, taken
from the page, run as `mage run` runs them; the lines and the quarantine table the page
shows are what the run prints.
"""
import contextlib
import io
import os
import re
import subprocess
import sys
from pathlib import Path

from mage_ai.data_preparation import contracts
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.tests.base_test import DBTestCase

PAGE = (Path(__file__).resolve().parents[3] / 'docs' / 'guides' / 'blocks'
        / 'contracts-quarantine.mdx')


def page_blocks(text):
    return {name: code + '\n' for name, code in
            re.findall(r'```(?:yaml|python) (\w+\.\w+)\n(.*?)\n```', text, re.DOTALL)}


def page_outputs(text):
    return re.findall(r'```text\n(.*?)\n```', text, re.DOTALL)


class ContractsQuarantineTutorialTest(DBTestCase):
    def test_the_tutorial_runs_as_written(self):
        from mage_ai.data_preparation.executors.executor_factory import ExecutorFactory

        text = PAGE.read_text()
        code = page_blocks(text)
        self.assertEqual(set(code), {'orders.yaml', 'load_orders.py', 'export_orders.py',
                                     'check.py'})
        folder = Path(self.repo_path) / contracts.CONTRACTS_FOLDER
        folder.mkdir(exist_ok=True)
        (folder / 'orders.yaml').write_text(code['orders.yaml'])
        self.addCleanup(lambda: (folder / 'orders.yaml').unlink(missing_ok=True))

        pipeline = Pipeline.create(f'orders_quality_{self.faker.unique.random_int()}',
                                   repo_path=self.repo_path)
        load = Block.create(f'{pipeline.uuid}_load_orders', 'data_loader', self.repo_path,
                            pipeline=pipeline, configuration=dict(contract='orders'))
        Path(load.file_path).write_text(code['load_orders.py'])
        export = Block.create(f'{pipeline.uuid}_export_orders', 'data_exporter',
                              self.repo_path, pipeline=pipeline,
                              upstream_block_uuids=[load.uuid])
        Path(export.file_path).write_text(code['export_orders.py'])
        pipeline = Pipeline.get(pipeline.uuid, repo_path=self.repo_path)

        printed = io.StringIO()
        with contextlib.redirect_stdout(printed):
            ExecutorFactory.get_pipeline_executor(pipeline).execute(
                analyze_outputs=False, update_status=False, run_tests=False,
            )
        run_output, quarantine_table = page_outputs(text)
        for line in run_output.splitlines():
            self.assertIn(line, printed.getvalue())

        data = pipeline.variable_manager.variables_dir
        # With the fault handler, so a crash in native code says where (the script died
        # with SIGABRT once in CI, with nothing shown).
        checked = subprocess.run(
            [sys.executable, '-X', 'faulthandler', '-c', code['check.py']],
            capture_output=True, text=True, env=dict(os.environ, MAGE_DATA_DIR=data),
        )
        self.assertEqual(checked.returncode, 0, checked.stderr[-6000:])
        self.assertEqual(checked.stdout.rstrip('\n'), quarantine_table)
