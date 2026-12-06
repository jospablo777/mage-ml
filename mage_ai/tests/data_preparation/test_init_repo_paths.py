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
