import os
import tempfile
from pathlib import Path
from unittest import mock

from typer.testing import CliRunner

from mage_ai.cli.main import app
from mage_ai.tests.base_test import TestCase

runner = CliRunner()


class InitTests(TestCase):
    @mock.patch('mage_ai.data_preparation.repo_manager.init_repo')
    @mock.patch('mage_ai.cli.main.os.getcwd')
    def test_init_project_with_path(self, mock_getcwd, mock_init_repo):
        mock_getcwd.return_value = 'home'
        result = runner.invoke(app, ['init', 'my_mage_project'])
        mock_init_repo.assert_called_once_with(
            'home/my_mage_project', project_type='standalone', cluster_type=None, project_uuid=None,
            into_existing=True,
        )
        assert result.exit_code == 0
        assert 'Initialized MageML project' in result.output

    def test_init_project_without_path(self):
        result = runner.invoke(app, ['init'])
        assert result.exit_code == 2
        assert 'Initialized MageML project' not in result.output

    def in_a_folder(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(folder.name)
        return Path(os.path.realpath(folder.name))

    def test_a_project_is_not_initialized_again(self):
        # `mage init .` in a project suggested `mage start ..`, the folder above (F-01).
        here = self.in_a_folder()
        assert runner.invoke(app, ['init', 'my shop']).exit_code == 0
        before = (here / 'my shop' / 'metadata.yaml').read_text()
        for folder, given in ((here, 'my shop'), (here / 'my shop', '.')):
            os.chdir(folder)
            result = runner.invoke(app, ['init', given])
            assert result.exit_code == 2
            assert 'Initialized MageML project' not in result.output
            assert 'it is a project already' in ' '.join(result.output.split())
            suggested = ''.join(result.output.split('mage start ')[1].splitlines())
            assert suggested == f"'{here}/my shop'"
        assert (here / 'my shop' / 'metadata.yaml').read_text() == before

    def test_a_file_is_not_a_project_folder(self):
        here = self.in_a_folder()
        (here / 'notes').write_text('text')
        result = runner.invoke(app, ['init', 'notes'])
        assert result.exit_code == 2
        assert 'is a file' in ' '.join(result.output.split())
        assert (here / 'notes').read_text() == 'text'

    def test_a_folder_with_files_is_completed_and_they_stay(self):
        # A repository made first, as `uv init` and GitHub do (F-02).
        here = self.in_a_folder()
        (here / 'README.md').write_text('# Mine')
        (here / '.gitignore').write_text('.venv\n/logs/\n')
        (here / 'transformers').mkdir()
        (here / 'transformers' / 'mine.py').write_text('x = 1')

        result = runner.invoke(app, ['init', '.'])
        assert result.exit_code == 0, result.output
        assert 'Initialized MageML project' in result.output
        assert (here / 'metadata.yaml').is_file()
        assert (here / 'pipelines').is_dir()
        assert (here / 'README.md').read_text() == '# Mine'
        assert (here / 'transformers' / 'mine.py').read_text() == 'x = 1'
        # Its .gitignore stays too, and the lines it lacks are said.
        assert (here / '.gitignore').read_text() == '.venv\n/logs/\n'
        missing = result.output.split('to .gitignore')[1]
        assert '.variables' in missing
        assert 'logs' not in [line.strip().strip('/') for line in missing.splitlines()]
