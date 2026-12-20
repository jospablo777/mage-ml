"""
git_files reads only files of the git repository (L-287). Its check compared path prefixes
without resolving symlinks, an absolute path replaced the repository folder, and with no
repository configured the folder was the server's working directory: any signed-in user,
viewers included, read files outside the project, the server's session key among them. A
branch given as --output=PATH made git show write a file.
"""
import asyncio
import os
import subprocess
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import git

from mage_ai.api.errors import ApiError
from mage_ai.api.resources.GitFileResource import GitFileResource


class GitFileResourcePathsTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        base = os.path.realpath(folder.name)
        self.repo_path = os.path.join(base, 'repo')
        self.outside = os.path.join(base, 'outside')
        os.makedirs(self.repo_path)
        os.makedirs(self.outside)
        with open(os.path.join(self.outside, 'secret.txt'), 'w') as file:
            file.write('SECRET-OUTSIDE')
        with open(os.path.join(self.repo_path, 'tracked.py'), 'w') as file:
            file.write('print(1)\n')
        with open(os.path.join(self.repo_path, '.gitignore'), 'w') as file:
            file.write('.env\n')
        with open(os.path.join(self.repo_path, '.env'), 'w') as file:
            file.write('SECRET-IGNORED')
        os.symlink(os.path.join(self.outside, 'secret.txt'),
                   os.path.join(self.repo_path, 'link.txt'))
        os.symlink(self.outside, os.path.join(self.repo_path, 'linkdir'))
        # A sibling folder whose name starts with the repository's: the prefix check let it.
        os.makedirs(self.repo_path + '-other')
        with open(os.path.join(self.repo_path + '-other', 'secret.txt'), 'w') as file:
            file.write('SECRET-SIBLING')
        repo = git.Repo.init(self.repo_path)
        subprocess.run(['git', '-C', self.repo_path, 'add', 'tracked.py', '.gitignore'],
                       check=True)
        self.manager = SimpleNamespace(
            repo=repo, repo_path=self.repo_path, modified_files=[], current_branch='main',
        )

    def read(self, pk, manager=None, **query):
        with patch('mage_ai.api.resources.GitFileResource.Git.get_manager',
                   return_value=manager or self.manager):
            resource = asyncio.run(GitFileResource.member(
                pk, None, query={key: [value] for key, value in query.items()},
            ))
        return resource.model

    def test_a_file_of_the_repository_is_read(self):
        self.assertEqual(self.read('tracked.py')['content'], 'print(1)\n')

    def test_files_outside_the_repository_are_refused(self):
        for pk in (
            os.path.join(self.outside, 'secret.txt'),
            '../outside/secret.txt',
            'link.txt',
            'linkdir/secret.txt',
            '../repo-other/secret.txt',
            '.git/config',
            '.env',
        ):
            with self.subTest(pk=pk):
                with self.assertRaises(ApiError):
                    self.read(pk)

    def test_without_a_repository_nothing_is_read(self):
        manager = SimpleNamespace(repo=None, repo_path=self.repo_path, modified_files=[],
                                  current_branch='main')
        with self.assertRaises(ApiError):
            self.read('tracked.py', manager=manager)

    def test_a_branch_that_looks_like_an_option_is_refused(self):
        target = os.path.join(self.outside, 'written')
        self.manager.modified_files = ['tracked.py']
        with self.assertRaises(ApiError):
            self.read('tracked.py', base_branch=f'--output={target}')
        self.assertFalse(any(name.startswith('written') for name in os.listdir(self.outside)))
