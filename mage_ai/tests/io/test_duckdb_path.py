"""
DUCKDB_DATABASE is a file relative to the project for every block language: Rust and R
blocks run in the project's folder, and Python opened it from the server's working
directory (I-949).
"""
import contextlib
import io
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from mage_ai.io import duckdb as duckdb_io
from mage_ai.io.duckdb import DuckDB, project_database


class ProjectDatabaseTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name).resolve()
        self.project = self.root / 'project'
        self.project.mkdir()
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(self.root)
        self.addCleanup(duckdb_io._warned.clear)

    def test_a_relative_file_is_in_the_project(self):
        self.assertEqual(project_database('database', str(self.project)),
                         str(self.project / 'database'))
        self.assertEqual(project_database('data/warehouse.duckdb', str(self.project)),
                         str(self.project / 'data' / 'warehouse.duckdb'))

    def test_memory_motherduck_and_absolute_paths_are_kept(self):
        for value in (':memory:', ':memory:shared', 'md:analytics', '/data/x.duckdb', '', None):
            self.assertEqual(project_database(value, str(self.project)), value)

    def test_a_file_only_in_the_working_directory_is_used_with_a_warning(self):
        (self.root / 'database').write_bytes(b'')
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            found = project_database('database', str(self.project))
            again = project_database('database', str(self.project))
        self.assertEqual(found, str(self.root / 'database'))
        self.assertEqual(again, found)
        self.assertEqual(output.getvalue().count('move it into the project'), 1)

    def test_the_project_file_wins_over_the_working_directory(self):
        (self.root / 'database').write_bytes(b'')
        (self.project / 'database').write_bytes(b'')
        self.assertEqual(project_database('database', str(self.project)),
                         str(self.project / 'database'))

    def test_a_connection_writes_in_the_project_not_the_working_directory(self):
        with mock.patch('mage_ai.settings.repo.get_repo_path', return_value=str(self.project)):
            loader = DuckDB(database='database', verbose=False)
            loader.execute('CREATE TABLE t AS SELECT 1 AS id')
            loader.close()
        self.assertTrue((self.project / 'database').is_file())
        self.assertFalse((self.root / 'database').exists())


if __name__ == '__main__':
    unittest.main()
