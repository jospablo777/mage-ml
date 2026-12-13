"""
The header asks for the git branch on every page and block run; setting up the git manager
(keys, git config, git commands) ran on the server's event loop and held every request.
"""
import asyncio
import time
from types import SimpleNamespace
from unittest.mock import patch

from mage_ai.api.resources.GitBranchResource import GitBranchResource
from mage_ai.tests.base_test import TestCase


class SlowGit:
    @property
    def current_branch(self):
        time.sleep(0.3)
        return 'main'


class GitBranchResourceTest(TestCase):
    def test_the_branch_is_read_without_holding_the_event_loop(self):
        preferences = SimpleNamespace(
            is_git_integration_enabled=lambda: True, sync_config={},
        )

        def slow_manager(*args, **kwargs):
            time.sleep(0.3)
            return SlowGit()

        async def scenario():
            ticks = []

            async def ticker():
                for _ in range(30):
                    ticks.append(time.monotonic())
                    await asyncio.sleep(0.02)

            with patch.object(GitBranchResource, 'get_git_manager', side_effect=slow_manager), \
                    patch('mage_ai.api.resources.GitBranchResource.get_preferences',
                          return_value=preferences):
                ticking = asyncio.ensure_future(ticker())
                await asyncio.sleep(0.05)
                resource = await GitBranchResource.member(
                    'test', None, meta={'_format': 'with_basic_details'},
                )
                await ticking
            gaps = [b - a for a, b in zip(ticks, ticks[1:])]
            return resource, max(gaps)

        resource, longest_gap = asyncio.run(scenario())
        self.assertEqual(resource.model['name'], 'main')
        self.assertLess(longest_gap, 0.2)


class GitBranchNameTest(TestCase):
    def test_a_branch_needs_a_name_before_git_runs(self):
        """POST /api/git_branches without a name ran `git switch -c` with no value and
        answered with git's error and a traceback, as a 500 (Linux campaign, L-063)."""
        from mage_ai.api.errors import ApiError
        from mage_ai.api.resources.GitCustomBranchResource import (
            GitCustomBranchResource,
        )

        for resource in (GitBranchResource, GitCustomBranchResource):
            for payload in ({}, {'name': ''}, {'name': '  '}, {'name': None}, {'name': 3},
                            {'name': '-c'}):
                with self.subTest(resource.__name__, payload=payload), \
                        patch.object(resource, 'get_git_manager') as manager, \
                        patch.object(resource, 'get_oauth_config', create=True,
                                     return_value=(None, None, None, None)):
                    with self.assertRaises(ApiError) as raised:
                        resource.create(payload, None)
                    self.assertEqual(raised.exception.code, 400)
                    manager.assert_not_called()

    def test_a_name_git_refuses_is_answered_with_gits_reason(self):
        """A name git refuses (100,000 characters) answered 500 with a traceback."""
        from git.exc import GitCommandError

        from mage_ai.api.errors import ApiError

        refused = GitCommandError(['git', 'switch', '-c', 'x'], 128,
                                  stderr="fatal: 'x' is not a valid branch name")
        with patch.object(GitBranchResource, 'get_git_manager') as manager:
            manager.return_value.switch_branch.side_effect = refused
            with self.assertRaises(ApiError) as raised:
                GitBranchResource.create({'name': 'x' * 100_000}, None)
        self.assertEqual(raised.exception.code, 400)
        self.assertIn('is not a valid branch name', raised.exception.message)

    def test_a_project_without_git_is_told_so(self):
        """In a project that is not a git repository the manager's repo is None, and creating
        a branch failed with "'NoneType' object has no attribute 'heads'" (500)."""
        from types import SimpleNamespace

        from mage_ai.api.errors import ApiError
        from mage_ai.api.resources.GitCustomBranchResource import (
            GitCustomBranchResource,
        )

        for resource in (GitBranchResource, GitCustomBranchResource):
            with self.subTest(resource.__name__), \
                    patch.object(resource, 'get_git_manager',
                                 return_value=SimpleNamespace(repo=None)), \
                    patch.object(resource, 'get_oauth_config', create=True,
                                 return_value=(None, None, None, None)):
                with self.assertRaises(ApiError) as raised:
                    resource.create({'name': 'feature'}, None)
                self.assertEqual(raised.exception.code, 400)
                self.assertIn('not a git repository', raised.exception.message)
