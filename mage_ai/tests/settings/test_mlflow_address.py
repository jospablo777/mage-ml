"""Where a project says its MLflow is (F-39)."""
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from mage_ai.settings.mlflow_address import (
    FROM_PROJECT,
    TRACKING_URI,
    project_tracking_uri,
    use_project_tracking_uri,
    user_tracking_uri,
)


class MlflowAddressTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.project = Path(os.path.realpath(folder.name), 'work', 'demo')
        self.project.mkdir(parents=True)
        environment = patch.dict(os.environ)
        environment.start()
        self.addCleanup(environment.stop)
        for name in (TRACKING_URI, FROM_PROJECT):
            os.environ.pop(name, None)

    def configure(self, text, project=None):
        (project or self.project).joinpath('metadata.yaml').write_text(text)

    def test_files_are_relative_to_the_project_and_servers_stay(self):
        work = self.project.parent
        for uri, expected in (
            ('sqlite:///../data/mlflow.db', f'sqlite:///{work}/data/mlflow.db'),
            ('sqlite:////data/mlflow.db', 'sqlite:////data/mlflow.db'),
            ('./mlruns', f'{self.project}/mlruns'),
            ('file:///data/mlruns', 'file:///data/mlruns'),
            ('http://mlflow:5000', 'http://mlflow:5000'),
            ('databricks', 'databricks'),
        ):
            with self.subTest(uri=uri):
                self.configure(f'mlflow:\n  tracking_uri: {uri}\n')
                self.assertEqual(project_tracking_uri(str(self.project)), expected)

    def test_no_setting_and_a_variable_that_is_not_set_change_nothing(self):
        for text in ('', 'project_type: standalone\n', 'mlflow:\n', 'mlflow: text\n',
                     "mlflow:\n  tracking_uri: \"{{ env_var('NOT_SET_HERE') }}\"\n"):
            with self.subTest(text=text):
                self.configure(text)
                use_project_tracking_uri(str(self.project))
                self.assertNotIn(TRACKING_URI, os.environ)

    def test_the_users_variable_wins(self):
        self.configure('mlflow:\n  tracking_uri: http://project:5000\n')
        os.environ[TRACKING_URI] = 'http://mine:5000'
        use_project_tracking_uri(str(self.project))
        self.assertEqual(os.environ[TRACKING_URI], 'http://mine:5000')
        self.assertEqual(user_tracking_uri(), 'http://mine:5000')

    def test_the_next_project_does_not_keep_the_address_of_the_last(self):
        self.configure('mlflow:\n  tracking_uri: http://first:5000\n')
        use_project_tracking_uri(str(self.project))
        self.assertEqual(os.environ[TRACKING_URI], 'http://first:5000')
        self.assertIsNone(user_tracking_uri())
        other = self.project.parent / 'other'
        other.mkdir()
        self.configure('project_type: standalone\n', other)
        use_project_tracking_uri(str(other))
        self.assertNotIn(TRACKING_URI, os.environ)

    def test_programs_a_project_starts_use_its_address(self):
        """What a command, the server and the workers they start see."""
        self.configure('mlflow:\n  tracking_uri: sqlite:///runs.db\n')
        child = 'import os; print(os.environ["MLFLOW_TRACKING_URI"])'
        script = ('import subprocess, sys; from mage_ai.settings.repo import set_repo_path; '
                  f'set_repo_path({str(self.project)!r}); '
                  f'subprocess.run([sys.executable, "-c", {child!r}], check=True)')
        found = subprocess.run([sys.executable, '-c', script], capture_output=True, text=True,
                               check=True, env=dict(os.environ, ENV='test'))
        self.assertEqual(found.stdout.strip().splitlines()[-1],
                         f'sqlite:///{self.project}/runs.db')
