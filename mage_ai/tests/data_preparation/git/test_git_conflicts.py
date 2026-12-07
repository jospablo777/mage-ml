"""
A merge, rebase or pull that stops on conflicts (I-940): git left the repository in the
middle of it, with conflict markers in the project's files, so a pipeline's metadata.yaml
no longer loaded and the editor could neither finish nor undo it. It is undone, and the
error names the conflicting files and what to do.
"""
import os
import subprocess
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

from mage_ai.data_preparation.git import Git, GitConflictError
from mage_ai.data_preparation.sync import AuthType
from mage_ai.tests.base_test import DBTestCase

ENV = dict(os.environ, GIT_AUTHOR_NAME='a', GIT_AUTHOR_EMAIL='a@example.com',
           GIT_COMMITTER_NAME='a', GIT_COMMITTER_EMAIL='a@example.com')


def git(folder, *args):
    return subprocess.run(['git', *args], cwd=folder, env=ENV, capture_output=True,
                          text=True, check=False)


def write(folder, name, text):
    with open(os.path.join(folder, name), 'w', encoding='utf-8') as file:
        file.write(text)


class GitConflictTest(unittest.TestCase):
    def setUp(self):
        # The merges MageML makes need an identity; CI's runner has none of its own.
        identity = patch.dict(os.environ, {k: v for k, v in ENV.items() if k.startswith('GIT_')})
        identity.start()
        self.addCleanup(identity.stop)
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.project = os.path.join(folder.name, 'project')
        os.makedirs(self.project)
        git(self.project, 'init', '-q', '-b', 'main')
        write(self.project, 'metadata.yaml', 'name: one\n')
        write(self.project, 'other.py', 'x = 1\n')
        git(self.project, 'add', '.')
        git(self.project, 'commit', '-qm', 'one')
        git(self.project, 'checkout', '-qb', 'feature')
        write(self.project, 'metadata.yaml', 'name: feature\n')
        git(self.project, 'commit', '-qam', 'feature')
        git(self.project, 'checkout', '-q', 'main')
        write(self.project, 'metadata.yaml', 'name: main\n')
        git(self.project, 'commit', '-qam', 'main')
        self.folder = folder.name
        cwd = os.getcwd()
        # Git() works in the folder the server runs in.
        os.chdir(self.project)
        self.addCleanup(os.chdir, cwd)

    def assert_untouched(self):
        self.assertEqual(git(self.project, 'status', '--porcelain').stdout, '')
        with open(os.path.join(self.project, 'metadata.yaml'), encoding='utf-8') as file:
            self.assertEqual(file.read(), 'name: main\n')
        git_dir = os.path.join(self.project, '.git')
        for leftover in ('MERGE_HEAD', 'rebase-merge', 'rebase-apply'):
            self.assertFalse(os.path.exists(os.path.join(git_dir, leftover)), leftover)

    def test_a_merge_that_conflicts_is_undone_and_names_the_files(self):
        with self.assertRaises(GitConflictError) as raised:
            Git(repo_path=self.project).merge_branch('feature')
        self.assertIn('Merging feature stopped on conflicts in metadata.yaml',
                      str(raised.exception))
        self.assertIn('the merge was undone', str(raised.exception))
        self.assert_untouched()

    def test_a_rebase_that_conflicts_is_undone(self):
        with self.assertRaises(GitConflictError) as raised:
            Git(repo_path=self.project).rebase_branch('feature')
        self.assertIn('the rebase was undone', str(raised.exception))
        self.assert_untouched()

    def test_a_merge_without_conflicts_still_merges(self):
        git(self.project, 'checkout', '-qb', 'clean', 'main~1')
        write(self.project, 'other.py', 'x = 2\n')
        git(self.project, 'commit', '-qam', 'clean')
        git(self.project, 'checkout', '-q', 'main')
        Git(repo_path=self.project).merge_branch('clean')
        with open(os.path.join(self.project, 'other.py'), encoding='utf-8') as file:
            self.assertEqual(file.read(), 'x = 2\n')

    def test_a_pull_that_conflicts_is_undone(self):
        # The remote has the feature's change on main; the project its own.
        remote = os.path.join(self.folder, 'remote.git')
        git(self.folder, 'clone', '-q', '--bare', self.project, remote)
        other = os.path.join(self.folder, 'other')
        git(self.folder, 'clone', '-q', remote, other)
        write(other, 'metadata.yaml', 'name: remote\n')
        git(other, 'commit', '-qam', 'remote')
        git(other, 'push', '-q', 'origin', 'main')
        write(self.project, 'metadata.yaml', 'name: local\n')
        git(self.project, 'commit', '-qam', 'local')
        git(self.project, 'remote', 'add', 'origin', remote)
        git(self.project, 'config', 'pull.rebase', 'false')

        manager = Git(repo_path=self.project)
        manager.auth_type = AuthType.HTTPS
        manager.origin = manager.repo.remotes['origin']
        with patch.object(Git, 'get_access_token', return_value=None), \
                patch.object(Git, 'check_connection', AsyncMock()):
            with self.assertRaises(GitConflictError) as raised:
                manager.pull()
        self.assertIn('Pulling main stopped on conflicts', str(raised.exception))
        self.assertEqual(git(self.project, 'status', '--porcelain').stdout, '')
        self.assertFalse(os.path.exists(os.path.join(self.project, '.git', 'MERGE_HEAD')))
        with open(os.path.join(self.project, 'metadata.yaml'), encoding='utf-8') as file:
            self.assertEqual(file.read(), 'name: local\n')


class ConflictAnswerTest(DBTestCase):
    def test_the_api_answers_409_with_what_to_do(self):
        import asyncio

        from mage_ai.api.operations.base import BaseOperation
        from mage_ai.api.operations.constants import OperationType
        from mage_ai.api.resources.GitBranchResource import GitBranchResource

        conflict = GitConflictError('Merging feature stopped on conflicts in metadata.yaml. '
                                    'Nothing was changed: the merge was undone.')
        from mage_ai.orchestration.db.models.oauth import Role
        from mage_ai.tests.factory import create_user

        Role.create_default_roles()
        owner = create_user(roles_new=[Role.get_role('Owner')])
        with patch('mage_ai.api.utils.REQUIRE_USER_AUTHENTICATION', True), \
                patch('mage_ai.api.policies.BasePolicy.REQUIRE_USER_AUTHENTICATION', True), \
                patch.object(GitBranchResource, 'member',
                          AsyncMock(side_effect=lambda pk, user, **kw:
                                    GitBranchResource(dict(name=pk), user, **kw))), \
                patch.object(GitBranchResource, 'update', AsyncMock(side_effect=conflict)):
            response = asyncio.run(BaseOperation(
                user=owner, action=OperationType.UPDATE, resource='git_branches', pk='main',
                payload=dict(git_branch=dict(action_type='merge')),
            ).execute())
        self.assertEqual(response['error']['code'], 409, response)
        self.assertIn('the merge was undone', response['error']['message'])
