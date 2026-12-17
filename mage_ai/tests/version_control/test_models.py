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


    def test_a_file_named_with_a_space_or_a_quote_is_one_path(self):
        # Names went into a command string that shlex split: "my notes.txt" was two paths,
        # and a quote made "No closing quotation" (Linux campaign, L-158).
        for name in ('my notes.txt', "it's.txt"):
            with self.subTest(name=name):
                path = os.path.join(self.repo, name)
                with open(path, 'w') as file:
                    file.write('first\n')
                git(self.repo, 'add', name)
                git(self.repo, 'commit', '-q', '-m', f'add {name}')
                with open(path, 'w') as file:
                    file.write('second\n')
                vc_file = models.File(name=name, project=self.project)
                vc_file.detail()
                self.assertIn('+second', '\n'.join(vc_file.diff))
                self.assertIn(name, models.File(name=name, project=self.project).diff_stats())
                vc_file.create()
                self.assertIn(name, git(self.repo, 'diff', '--cached', '--name-only'))
                git(self.repo, 'reset', '-q', '--', name)
                vc_file.delete()
                with open(path) as file:
                    self.assertEqual(file.read(), 'first\n')

    def test_a_branch_named_with_a_space_is_one_name(self):
        with open(os.path.join(self.repo, 'a.txt'), 'w') as file:
            file.write('a\n')
        git(self.repo, 'add', 'a.txt')
        git(self.repo, 'commit', '-q', '-m', 'a')
        current = git(self.repo, 'rev-parse', '--abbrev-ref', 'HEAD').strip()
        branch = models.Branch(name=f'-D {current}', project=self.project)
        branch.create()
        # One branch of that name, or a refusal by git; never "-D" read as an option.
        self.assertIn(current, git(self.repo, 'branch', '--format=%(refname:short)'))


class VersionControlProjectNameTest(unittest.TestCase):
    def test_a_project_is_a_folder_of_the_base_path(self):
        """POST /api/version_control_projects with uuid "../x" ran `git init` in a folder
        beside the base path, and DELETE then removes that folder's .git: an absolute uuid
        reached any repository the server's user can write (Linux campaign, L-066)."""
        with tempfile.TemporaryDirectory() as root:
            base = os.path.join(root, 'base')
            outside = os.path.join(root, 'outside')
            os.makedirs(base)
            os.makedirs(outside)
            with patch.object(models, 'base_repo_path', lambda: base), \
                    patch.object(models, 'platform_settings', lambda: {}), \
                    patch.object(models, 'update_settings', lambda settings: None):
                for uuid in ('../outside', outside, '', '.', '..', 'a/b', None):
                    with self.subTest(uuid=uuid), self.assertRaises(ValueError):
                        models.Project.create(uuid)
                    with self.subTest(uuid=uuid), self.assertRaises(ValueError):
                        models.Project.load(uuid=uuid)
            self.assertEqual(os.listdir(outside), [])
            self.assertEqual(os.listdir(base), [])

    def test_the_api_refuses_a_project_outside_the_base_path(self):
        from mage_ai.api.errors import ApiError
        from mage_ai.api.resources.VersionControlProjectResource import (
            VersionControlProjectResource,
        )

        with self.assertRaises(ApiError) as raised:
            asyncio.run(VersionControlProjectResource.create({'uuid': '../x'}, None))
        self.assertEqual(raised.exception.code, 400)
        with self.assertRaises(ApiError) as raised:
            VersionControlProjectResource.get_model('..%2Fx')
        self.assertEqual(raised.exception.code, 404)

    def test_a_listed_project_outside_the_base_path_is_left_out(self):
        """A uuid saved before the check (an absolute path) made every listing fail."""
        with tempfile.TemporaryDirectory() as base:
            os.makedirs(os.path.join(base, 'good'))
            settings = {'version_control': {'good': {}, '/elsewhere/repo': {}, '../up': {}}}
            with patch.object(models, 'base_repo_path', lambda: base), \
                    patch.object(models, 'platform_settings', lambda: settings), \
                    patch.object(models.Project, 'hydrate', lambda self, user=None: self):
                self.assertEqual([p.uuid for p in models.Project.load_all()], ['good'])
