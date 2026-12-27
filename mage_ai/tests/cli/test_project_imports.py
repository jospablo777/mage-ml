"""
Project code is importable in mage run as in the notebook and in exported services: the
CLI put only the project's parent on the path, so `from utils.helpers import ...` in a
block failed with No module named 'utils' on the first mage run.
"""
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path


class ProjectImportsTest(unittest.TestCase):
    def test_a_block_imports_project_code_by_its_folder_name(self):
        directory = tempfile.mkdtemp()
        env = dict(os.environ, MAGE_DATA_DIR=os.path.join(directory, 'data'),
                   DISABLE_USAGE_STATISTICS='1')
        cli = [sys.executable, '-m', 'mage_ai.cli.main']
        subprocess.run(cli + ['init', 'proj'], cwd=directory, env=env, check=True,
                       capture_output=True)
        project = Path(directory) / 'proj'
        (project / 'utils').mkdir(exist_ok=True)
        (project / 'utils' / '__init__.py').write_text('')
        (project / 'utils' / 'helpers.py').write_text('ANSWER = 42\n')
        (project / 'data_loaders' / 'load_answer.py').write_text(textwrap.dedent('''
            import pandas as pd
            from utils.helpers import ANSWER

            @data_loader
            def load(*args, **kwargs):
                return pd.DataFrame({'answer': [ANSWER]})
        '''))
        pipeline = project / 'pipelines' / 'answers'
        pipeline.mkdir(parents=True)
        (pipeline / '__init__.py').write_text('')
        (pipeline / 'metadata.yaml').write_text(textwrap.dedent('''
            blocks:
            - downstream_blocks: []
              language: python
              name: load_answer
              type: data_loader
              upstream_blocks: []
              uuid: load_answer
            name: answers
            type: python
            uuid: answers
        '''))
        # Run from elsewhere: the working folder is not the project.
        result = subprocess.run(cli + ['run', str(project), 'answers'], cwd='/', env=env,
                                capture_output=True, text=True, timeout=300)
        self.assertEqual(result.returncode, 0, result.stdout[-3000:] + result.stderr[-3000:])
        self.assertIn('Pipeline run completed.', result.stdout)

    def test_an_installed_package_keeps_its_name(self):
        from mage_ai.shared.import_path import add_project_to_sys_path

        before = list(sys.path)
        # Another test in this process may have put /tmp on the path already.
        sys.path[:] = [p for p in before if p not in ('/tmp', '/tmp/some_project')]
        try:
            add_project_to_sys_path('/tmp/some_project')
            # The project before the folder it is in, whose utils/ hid the project's.
            self.assertEqual(sys.path[-2:], ['/tmp/some_project', '/tmp'])
            # Already on the path: not added twice.
            add_project_to_sys_path('/tmp/some_project')
            self.assertEqual(sys.path.count('/tmp/some_project'), 1)
        finally:
            sys.path[:] = before

    def test_a_folder_does_not_hide_a_package_installed_as_editable(self):
        # setuptools finds some editable installs with a finder that Python asks last: the
        # folder next to the project answered first, as a package without any code (F-33).
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for folder in ('repository/tools_f33', 'repository/project/helpers_f33',
                           'repository/helpers_f33', 'elsewhere/tools_f33'):
                (root / folder).mkdir(parents=True)
            (root / 'repository' / 'project' / 'helpers_f33' / '__init__.py').write_text(
                "WHERE = 'project'")
            (root / 'repository' / 'helpers_f33' / '__init__.py').write_text(
                "WHERE = 'next to it'")
            (root / 'repository' / 'plain_f33').mkdir()
            (root / 'repository' / 'plain_f33' / 'code.py').write_text('ANSWER = 42')
            installed = root / 'elsewhere' / 'tools_f33' / '__init__.py'
            installed.write_text("WHERE = 'installed'")
            code = textwrap.dedent(f'''
                import importlib.util, sys
                from mage_ai.shared.import_path import add_project_to_sys_path

                class Editable:
                    @classmethod
                    def find_spec(cls, name, path=None, target=None):
                        if name == 'tools_f33':
                            return importlib.util.spec_from_file_location(name, {str(installed)!r})

                sys.meta_path.append(Editable)
                add_project_to_sys_path({str(root / 'repository' / 'project')!r})
                import helpers_f33, plain_f33.code, tools_f33
                print(tools_f33.WHERE, helpers_f33.WHERE, plain_f33.code.ANSWER, sep=', ')
            ''')
            result = subprocess.run([sys.executable, '-c', code], capture_output=True, text=True,
                                    cwd=Path(__file__).resolve().parents[3], timeout=120)
            self.assertEqual(result.stdout.strip(), 'installed, project, 42', result.stderr)


class WorkerImportsTest(unittest.TestCase):
    """What a worker process with an environment of its own finds first (F-32, F-33)."""

    def worker_finds(self, code: str, files: dict) -> str:
        from mage_ai.data_preparation.warm_workers import worker_env
        from mage_ai.pipeline_services.runtime import worker

        with tempfile.TemporaryDirectory() as directory:
            root = Path(os.path.realpath(directory))
            for name, text in files.items():
                (root / name).parent.mkdir(parents=True, exist_ok=True)
                (root / name).write_text(text)
            project = root / 'project'
            project.mkdir(exist_ok=True)
            env = worker_env(str(project), 1)
            # As in an installation from PyPI, without what the test run's own path adds.
            env['PYTHONPATH'] = env['PYTHONPATH'].split(os.pathsep)[-1]
            script = ('import runpy, sys\n'
                      f'sys.path.insert(0, {str(Path(worker.__file__).parent)!r})\n'
                      f'sys.path.insert(1, {str(root / "site")!r})\n'
                      f'module = runpy.run_path({worker.__file__!r})\n'
                      f"module['main'].__globals__['serve'] = lambda: None\n"
                      "module['main']()\n" + textwrap.dedent(code))
            result = subprocess.run([sys.executable, '-c', script], capture_output=True,
                                    text=True, env=env, timeout=120)
            self.assertEqual(result.returncode, 0, result.stderr)
            return result.stdout.strip()

    def test_mageml_gives_a_worker_its_own_code_and_no_other_package(self):
        from mage_ai.data_preparation.warm_workers import worker_env

        folder = Path(worker_env('/tmp/project', 1)['PYTHONPATH'].split(os.pathsep)[-1])
        self.assertEqual([p.name for p in folder.iterdir()], ['mage_ai'])
        import mage_ai

        found = self.worker_finds('''
            import mage_ai
            from mage_ai.data_preparation.decorators import transformer
            print(mage_ai.__file__)
        ''', {})
        self.assertEqual(found, mage_ai.__file__)

    def test_an_installed_package_wins_over_a_project_folder_as_in_mage_run(self):
        found = self.worker_finds('''
            import both_f33, sql
            print(both_f33.WHERE, sql.WHERE)
        ''', {
            'site/both_f33/__init__.py': "WHERE = 'installed'",
            'project/both_f33/__init__.py': "WHERE = 'project'",
            # A name of a file next to MageML's worker.py.
            'project/sql/__init__.py': "WHERE = 'project'",
        })
        self.assertEqual(found, 'installed project')
