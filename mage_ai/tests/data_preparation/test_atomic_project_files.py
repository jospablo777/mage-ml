"""
The project's metadata.yaml, the Git preferences, an integration pipeline's catalog and the
Spark jobs cache are rewritten while requests read them. Each save renames a complete new
file over the old one (a new inode), so a reader never finds it empty or cut (I-927, I-929).
"""
import os
import tempfile

import yaml

from mage_ai.data_preparation.preferences import Preferences
from mage_ai.data_preparation.repo_manager import RepoConfig
from mage_ai.tests.base_test import TestCase


class AtomicProjectFilesTest(TestCase):
    def setUp(self):
        super().setUp()
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.project = folder.name

    def test_the_project_settings_are_replaced_whole(self):
        path = os.path.join(self.project, 'metadata.yaml')
        with open(path, 'w', encoding='utf-8') as file:
            file.write('project_type: standalone\nvariables_dir: /data\n')
        os.chmod(path, 0o640)
        before = os.stat(path).st_ino

        RepoConfig(repo_path=self.project).save(help_improve_mage=False)

        self.assertNotEqual(os.stat(path).st_ino, before)
        self.assertEqual(oct(os.stat(path).st_mode & 0o777), '0o640')
        with open(path, encoding='utf-8') as file:
            saved = yaml.safe_load(file)
        self.assertEqual(saved['variables_dir'], '/data')
        self.assertFalse(saved['help_improve_mage'])
        self.assertEqual(os.listdir(self.project), ['metadata.yaml'])

    def test_the_git_preferences_are_replaced_whole(self):
        preferences = Preferences(repo_path=self.project)
        preferences.update_preferences(dict(sync_config=dict(branch='main')))
        path = preferences.preferences_file_path
        before = os.stat(path).st_ino

        preferences.update_preferences(dict(sync_config=dict(branch='next')))

        self.assertNotEqual(os.stat(path).st_ino, before)
        with open(path, encoding='utf-8') as file:
            self.assertEqual(yaml.safe_load(file)['sync_config'], dict(branch='next'))
        self.assertEqual(os.listdir(os.path.dirname(path)), [os.path.basename(path)])

    def test_the_file_editor_replaces_files_whole(self):
        import asyncio

        from mage_ai.data_preparation.models.file import File

        os.makedirs(os.path.join(self.project, 'transformers'))
        path = os.path.join(self.project, 'transformers', 'clean.py')
        File.write(self.project, 'transformers', 'clean.py', 'x = 1\n')
        before = os.stat(path).st_ino
        File.write(self.project, 'transformers', 'clean.py', 'x = 2\n')
        self.assertNotEqual(os.stat(path).st_ino, before)
        with open(path, encoding='utf-8') as file:
            self.assertEqual(file.read(), 'x = 2\n')

        before = os.stat(path).st_ino
        asyncio.run(File.write_async(self.project, 'transformers', 'clean.py', 'x = 3\n'))
        self.assertNotEqual(os.stat(path).st_ino, before)
        with open(path, encoding='utf-8') as file:
            self.assertEqual(file.read(), 'x = 3\n')

        File.write(self.project, 'transformers', 'logo.png', b'\x89PNG\r\n')
        with open(os.path.join(self.project, 'transformers', 'logo.png'), 'rb') as file:
            self.assertEqual(file.read(), b'\x89PNG\r\n')
        self.assertEqual(
            sorted(os.listdir(os.path.join(self.project, 'transformers'))),
            ['clean.py', 'logo.png'],
        )

    def test_saves_at_once_keep_their_versions_and_never_fail(self):
        # Each save also writes a version; pruning old versions took another save's
        # temporary file for one and removed it under that save (I-932).
        import threading
        from unittest.mock import patch

        from mage_ai.data_preparation.models import file as file_module
        from mage_ai.data_preparation.models.file import File

        os.makedirs(os.path.join(self.project, 'data_loaders'))
        File.write(self.project, 'data_loaders', 'load.py', 'x = 0\n')
        versions = File.file_path_versions_dir(self.project, 'data_loaders', 'load.py')
        with open(os.path.join(versions, '.DS_Store'), 'w', encoding='utf-8') as file:
            file.write('')
        errors = []

        def save(k):
            for n in range(150):
                try:
                    File.write(self.project, 'data_loaders', 'load.py',
                               f'x = {k}_{n}\n' + '#\n' * 2000)
                except Exception as error:
                    errors.append(repr(error))

        # Every save in the same few seconds: several share a version's name, and the
        # pruning runs on each.
        with patch.object(file_module, 'MAX_NUMBER_OF_FILE_VERSIONS', 3):
            threads = [threading.Thread(target=save, args=(k,)) for k in range(4)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()

        self.assertEqual(errors, [])
        names = os.listdir(versions)
        self.assertEqual([n for n in names if n.endswith('.writing')], [])
        self.assertIn('.DS_Store', names)
        listed = File('load.py', 'data_loaders', self.project).file_versions()
        self.assertTrue(listed)
        self.assertTrue(all(version.filename.isdigit() for version in listed))
        self.assertEqual(
            [v.filename for v in listed],
            sorted((v.filename for v in listed), key=int, reverse=True),
        )
