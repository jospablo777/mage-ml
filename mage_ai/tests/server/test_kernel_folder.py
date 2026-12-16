import os
import tempfile
import unittest
from unittest import mock

from mage_ai.server import active_kernel


class KernelFolderTest(unittest.TestCase):
    """The editor's kernel runs blocks in the project folder, as triggered runs do (I-1061)."""

    def test_the_kernel_starts_in_the_project_folder(self):
        with tempfile.TemporaryDirectory() as project:
            manager = mock.MagicMock(kernel_name='python3')
            with mock.patch('mage_ai.settings.repo.get_repo_path', return_value=project), \
                    mock.patch.object(active_kernel.active_kernel, 'kernel', manager), \
                    mock.patch.object(active_kernel, '_replace_client'), \
                    mock.patch.object(active_kernel, 'use_private_sockets'):
                active_kernel.start_kernel()
            folder = manager.start_kernel.call_args.kwargs.get('cwd')
            self.assertEqual(
                folder, project,
                f'the kernel started in {folder!r}, expected the project {project!r}',
            )

    def test_a_missing_project_folder_leaves_the_kernel_where_the_server_is(self):
        missing = os.path.join(tempfile.gettempdir(), 'no-such-mage-project')
        with mock.patch('mage_ai.settings.repo.get_repo_path', return_value=missing):
            folder = active_kernel._kernel_cwd()
        self.assertIsNone(
            folder, f'expected no folder for a missing project, got {folder!r}',
        )


if __name__ == '__main__':
    unittest.main()
