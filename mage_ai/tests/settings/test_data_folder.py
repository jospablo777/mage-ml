"""Which folder of the data folder is a project's (F-44)."""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from mage_ai.settings import data_folder

READ = ('import json, sys; from mage_ai.settings.repo import get_variables_dir, set_repo_path; '
        'set_repo_path(sys.argv[1]); print(json.dumps(get_variables_dir()))')


class DataFolderTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(os.path.realpath(tempfile.mkdtemp()))
        self.addCleanup(shutil.rmtree, self.root, True)
        self.data = self.root / 'data'
        self.first, self.second = self.project('a'), self.project('b')
        data_folder._found.clear()

    def project(self, parent):
        folder = self.root / parent / 'demo'
        folder.mkdir(parents=True)
        folder.joinpath('metadata.yaml').write_text('project_type: standalone\n')
        return folder

    def folder(self, project):
        """As a new process finds it."""
        data_folder._found.clear()
        return Path(data_folder.own_data_folder(str(self.data), 'demo', str(project)))

    def test_two_projects_of_one_name_have_a_folder_each(self):
        self.assertEqual(self.folder(self.first), self.data / 'demo')
        apart = self.folder(self.second)
        self.assertEqual(apart.name, f'demo-{data_folder.path_digest(str(self.second))}')
        self.assertEqual(self.folder(self.first), self.data / 'demo')
        # Its choice stays when the first project is deleted.
        shutil.rmtree(self.first)
        self.assertEqual(self.folder(self.second), apart)

    def test_a_project_keeps_the_folder_it_had_and_takes_it_along_when_it_moves(self):
        self.data.joinpath('demo').mkdir(parents=True)
        self.data.joinpath('demo', 'mage-ai.db').write_text('runs')
        self.assertEqual(self.folder(self.first), self.data / 'demo')
        moved = self.root / 'c' / 'demo'
        moved.parent.mkdir()
        self.first.rename(moved)
        self.assertEqual(self.folder(moved), self.data / 'demo')
        self.assertEqual(data_folder.owner_of(str(self.data / 'demo')), str(moved))

    def test_a_folder_that_is_not_a_project_claims_nothing(self):
        empty = self.root / 'c' / 'demo'
        empty.mkdir(parents=True)
        self.folder(empty)
        self.assertEqual(self.folder(self.first), self.data / 'demo')

    def test_the_digest_is_the_one_the_rust_cli_computes(self):
        # rust/mageml_cli/src/project.rs has the same pair.
        self.assertEqual(data_folder.path_digest('/work/a/demo'), '40679af5')

    def read(self, project, **env):
        found = subprocess.run(
            [sys.executable, '-c', READ, str(project)], capture_output=True, text=True,
            env={**{k: v for k, v in os.environ.items() if k != 'ENV'},
                 'MAGE_DATA_DIR': str(self.data), **env})
        self.assertEqual(found.returncode, 0, found.stderr)
        return Path(json.loads(found.stdout.strip().splitlines()[-1]))

    def test_an_exact_folder_is_shared_by_copies_of_a_project(self):
        shared = str(self.root / 'shared')
        for project in (self.first, self.second):
            self.assertEqual(self.read(project, MAGE_PROJECT_DATA_DIR=shared), Path(shared))
        self.assertEqual(self.read(self.first), self.data / 'demo')
        self.assertNotEqual(self.read(self.second), self.data / 'demo')
