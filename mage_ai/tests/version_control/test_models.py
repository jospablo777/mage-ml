"""
The version control page runs git for a project (mage_ai/version_control/models.py). Its
commands went through a shell: a commit message "Prices in $USD, made by `id -un`" was
committed as "Prices in , made by <user>", the backticks run as a command; one with double
quotes failed (Linux campaign, L-065).
"""
import asyncio
import os
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from mage_ai.version_control import models


def git(repo, *args):
    return subprocess.run(['git', '-C', repo, *args], capture_output=True, text=True,
                          check=True).stdout


class VersionControlCommandsTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.base = folder.name
        self.repo = os.path.join(self.base, 'proj')
        os.makedirs(self.repo)
        git(self.repo, 'init', '-q')
        git(self.repo, 'config', 'user.email', 'campaign@example.com')
        git(self.repo, 'config', 'user.name', 'campaign')
        patcher = patch.object(models, 'base_repo_path', lambda: self.base)
        patcher.start()
        self.addCleanup(patcher.stop)
        project = models.Project.__new__(models.Project)
        project.uuid = 'proj'
        self.project = project

    def test_a_commit_message_is_committed_as_written(self):
        marker = os.path.join(self.base, 'ran')
        message = (f'Prices in $USD, made by `touch {marker}` and $(touch {marker}); '
                   'say "hi" and \'bye\' \\ done')
        with open(os.path.join(self.repo, 'a.txt'), 'w') as file:
            file.write('a\n')
        git(self.repo, 'add', 'a.txt')
        file = models.File(name='a.txt', project=self.project)
        asyncio.run(file.update_async(commit=message))
        self.assertEqual(git(self.repo, 'log', '-1', '--format=%B').strip(), message)
        self.assertFalse(os.path.exists(marker))
