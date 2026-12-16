"""`mage init` makes the data folder in the home folder, not a folder named ~ where it runs,
and the new project's files have today's times (I-906)."""
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from mage_ai.data_preparation import repo_manager


class InitRepoPathsTest(unittest.TestCase):
    def test_no_folder_named_tilde_and_fresh_file_times(self):
        with tempfile.TemporaryDirectory() as work, tempfile.TemporaryDirectory() as home:
            cwd = os.getcwd()
            os.chdir(work)
            try:
                with patch.dict(os.environ, {'HOME': home}), \
                        patch.object(repo_manager, 'DEFAULT_MAGE_DATA_DIR',
                                     os.path.join('~', '.mage_data')):
                    os.environ.pop(repo_manager.MAGE_DATA_DIR_ENV_VAR, None)
                    repo_manager.init_repo(os.path.join(work, 'project'))
            finally:
                os.chdir(cwd)
            self.assertFalse(Path(work, '~').exists())
            self.assertTrue(Path(home, '.mage_data').is_dir())
            metadata = Path(work, 'project', 'metadata.yaml')
            ages = [time.time() - os.stat(f).st_atime for f in (
                metadata, Path(work, 'project', 'requirements.txt'),
            )]
            self.assertLess(max(ages), 120, ages)

    def test_generated_folders_are_left_out_of_git(self):
        with tempfile.TemporaryDirectory() as work:
            repo_manager.init_repo(os.path.join(work, 'project'))
            ignored = Path(work, 'project', '.gitignore').read_text().splitlines()
        # Report renders and their schedule state are this server's, not the project's code.
        for entry in ('.mage/build/', '.mage/reports/', '.mage/apps/', '.mage/sharing/',
                      '.mage/*.lock', '.variables/'):
            self.assertIn(entry, ignored)

    def test_duckdb_databases_are_left_out_of_git(self):
        # The default profile's DuckDB file (DUCKDB_DATABASE: database) sat in the project
        # root, where git add committed the data (I-1062).
        import shutil
        import subprocess

        if not shutil.which('git'):
            self.skipTest('git is not installed')
        with tempfile.TemporaryDirectory() as work:
            project = os.path.join(work, 'project')
            repo_manager.init_repo(project)
            subprocess.run(['git', 'init', '-q', project], check=True)
            paths = ['database', 'database.wal', 'data/dev.duckdb', 'data/dev.duckdb.wal',
                     'pipelines/database/metadata.yaml', 'data/orders.parquet']
            result = subprocess.run(
                ['git', 'check-ignore', '--no-index', *paths], cwd=project,
                capture_output=True, text=True,
            )
        ignored = set(result.stdout.split())
        for path in paths[:4]:
            self.assertIn(path, ignored, f'{path} should be ignored by a new project')
        for path in paths[4:]:
            self.assertNotIn(path, ignored, f'{path} should stay in git')


class InitRepoModesTest(unittest.TestCase):
    """A new project's files take their modes from the user's umask, as files the user makes
    do: the template's own modes made io_config.yaml, where credentials go, readable by every
    user of the host under umask 077."""

    def modes(self, root: Path):
        found = {}
        for folder, folders, files in os.walk(root):
            for name in folders + files:
                path = Path(folder, name)
                found[path.relative_to(root).as_posix()] = os.stat(path).st_mode & 0o777
        found['.'] = os.stat(root).st_mode & 0o777
        return found

    def init_with_umask(self, umask: int, work: str) -> Path:
        previous = os.umask(umask)
        try:
            repo_manager.init_repo(os.path.join(work, 'project'))
        finally:
            os.umask(previous)
        return Path(work, 'project')

    def test_umask_077_keeps_the_project_private(self):
        with tempfile.TemporaryDirectory() as work:
            project = self.init_with_umask(0o077, work)
            modes = self.modes(project)
        open_to_others = {path: oct(mode) for path, mode in modes.items() if mode & 0o077}
        self.assertEqual(open_to_others, {})
        self.assertEqual(modes['io_config.yaml'], 0o600)
        self.assertEqual(modes['.'], 0o700)

    def test_umask_022_gives_no_group_write(self):
        with tempfile.TemporaryDirectory() as work:
            modes = self.modes(self.init_with_umask(0o022, work))
        group_writable = {path: oct(mode) for path, mode in modes.items() if mode & 0o022}
        self.assertEqual(group_writable, {})
        self.assertEqual(modes['metadata.yaml'], 0o644)

    def test_a_read_only_template_gives_files_the_owner_can_change(self):
        from mage_ai.data_preparation.templates.utils import copy_template_directory

        with tempfile.TemporaryDirectory() as work:
            source = Path(work, 'template')
            Path(source, 'folder').mkdir(parents=True)
            Path(source, 'folder', 'block.py').write_text('x = 1\n')
            for path in (Path(source, 'folder', 'block.py'), Path(source, 'folder'), source):
                path.chmod(0o555 if path.is_dir() else 0o444)
            try:
                copy_template_directory(str(source), str(Path(work, 'project')))
                Path(work, 'project', 'folder', 'block.py').write_text('x = 2\n')
                Path(work, 'project', 'folder', 'new.py').write_text('')
            finally:
                for path in (source, Path(source, 'folder')):
                    path.chmod(0o755)


class InitRepoDatabaseTest(unittest.TestCase):
    def test_init_opens_no_database(self):
        """`mage init shop` run in a folder named `work` made an empty database in the data
        folder under `work`: the metadata database opened at import time, before any
        project was chosen."""
        import subprocess
        import sys

        with tempfile.TemporaryDirectory() as root:
            work = Path(root, 'work')
            work.mkdir()
            env = {k: v for k, v in os.environ.items() if k not in ('ENV', 'PYTEST_XDIST_WORKER')}
            env.update(MAGE_DATA_DIR=str(Path(root, 'data')))
            env.pop('MAGE_DATABASE_CONNECTION_URL', None)
            subprocess.run([sys.executable, '-c', (
                'import sys\n'
                'from mage_ai.data_preparation.repo_manager import init_repo\n'
                'init_repo("shop")\n'
                'assert "mage_ai.orchestration.db" not in sys.modules\n'
            )], cwd=work, env=env, check=True)
            made = sorted(p.name for p in Path(root, 'data').iterdir())
        self.assertEqual(made, ['shop'])
