"""
The project is trusted for git (safe.directory) through the environment of the git commands
MageML runs, not by writing the user's ~/.gitconfig (I-922): every Git() wrote it, replacing
the user's own safe.directory entries with the project's path, and requests at once failed
on the file's lock with a 500.
"""
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from mage_ai.data_preparation import git as mage_git
from mage_ai.data_preparation.git import trust_directory


class SafeDirectoryTest(unittest.TestCase):
    def setUp(self):
        home = tempfile.TemporaryDirectory()
        self.addCleanup(home.cleanup)
        self.home = home.name
        keys = [k for k in os.environ if k.startswith('GIT_CONFIG_')]
        environment = patch.dict(os.environ, {'HOME': self.home})
        environment.start()
        self.addCleanup(environment.stop)
        for key in keys:
            os.environ.pop(key, None)
        Path(self.home, '.gitconfig').write_text(
            '[safe]\n\tdirectory = /the/users/own/repo\n\tdirectory = /another/one\n'
            '[user]\n\tname = Someone\n')
        self.before = Path(self.home, '.gitconfig').read_text()

    def git_sees(self, *args, cwd=None):
        return subprocess.run(['git', *args], cwd=cwd, capture_output=True, text=True,
                              env=dict(os.environ)).stdout.split('\n')

    def test_the_users_gitconfig_is_left_as_it_is(self):
        with tempfile.TemporaryDirectory() as project:
            subprocess.run(['git', 'init', '-q', project], check=True)
            # Git() works in the folder the server runs in.
            cwd = os.getcwd()
            os.chdir(project)
            self.addCleanup(os.chdir, cwd)
            for _ in range(3):
                mage_git.Git(repo_path=project, setup_repo=False)
            project = os.getcwd()
            self.assertEqual(Path(self.home, '.gitconfig').read_text(), self.before)
            # Git itself sees the project as safe, and the user's entries are still there.
            trusted = self.git_sees('config', '--get-all', 'safe.directory')
            self.assertIn(Path(project).as_posix(), trusted)
            self.assertIn('/the/users/own/repo', trusted)
            self.assertIn('/another/one', trusted)

    def test_a_path_is_trusted_once(self):
        trust_directory('/projects/a')
        trust_directory('/projects/b')
        trust_directory('/projects/a')
        self.assertEqual(os.environ['GIT_CONFIG_COUNT'], '2')
        self.assertEqual({os.environ['GIT_CONFIG_VALUE_0'], os.environ['GIT_CONFIG_VALUE_1']},
                         {'/projects/a', '/projects/b'})

    def test_the_repositorys_identity_is_written_once(self):
        from types import SimpleNamespace

        with tempfile.TemporaryDirectory() as project:
            subprocess.run(['git', 'init', '-q', project], check=True)
            settings = SimpleNamespace(username='Ana', email='ana@example.com',
                                       remote_repo_link=None, repo_path=project,
                                       auth_type=None, branch=None)
            with patch.object(mage_git.Git, '__init__', lambda self, **kw: None):
                manager = mage_git.Git()
            import git as gitpython

            manager.repo = gitpython.Repo(project)
            manager.git_config = settings
            manager.repo_path = project
            writes = []
            original = gitpython.Repo.config_writer

            def counting(repo, *args, **kwargs):
                writes.append(1)
                return original(repo, *args, **kwargs)

            with patch.object(gitpython.Repo, 'config_writer', counting):
                manager._Git__set_git_config()
                manager._Git__set_git_config()
            self.assertEqual(len(writes), 2)  # name and email, the first time only
            reader = manager.repo.config_reader()
            self.assertEqual(reader.get_value('user', 'name'), 'Ana')
            self.assertEqual(Path(self.home, '.gitconfig').read_text(), self.before)


if __name__ == '__main__':
    unittest.main()
