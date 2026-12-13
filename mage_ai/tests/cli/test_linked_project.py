"""
A project opened through a symbolic link is the same project as its real folder (L-048): its
data folder and the paths stored in its database are the real ones, and the data an older
MageML kept under the link's name is adopted.
"""
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from mage_ai.orchestration.db import db_connection
from mage_ai.orchestration.db.models.schedules import (
    GenericJob,
    PipelineSchedule,
    adopt_resolved_repo_paths,
)
from mage_ai.settings import repo
from mage_ai.tests.base_test import DBTestCase

ROOT = Path(__file__).resolve().parents[3]


def count(database: Path, table: str) -> int:
    with closing(sqlite3.connect(database)) as connection:
        return connection.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0]


class LinkedProjectRunTest(unittest.TestCase):
    def test_runs_through_a_link_are_the_runs_of_the_real_folder(self):
        work = Path(tempfile.mkdtemp(prefix='linked_project_'))
        self.addCleanup(shutil.rmtree, work, True)
        env = dict(os.environ, MAGE_DATA_DIR=str(work / 'data'),
                   DISABLE_AUTO_BROWSER_OPEN='1', PYTHONPATH=str(ROOT))
        for name in ('ENV', 'MAGE_DATABASE_CONNECTION_URL', 'MAGE_REPO_PATH'):
            env.pop(name, None)

        def mage(*args):
            done = subprocess.run([sys.executable, '-m', 'mage_ai.cli.main', *args], cwd=work,
                                  env=env, capture_output=True, text=True, timeout=300)
            self.assertEqual(done.returncode, 0, done.stdout + done.stderr)

        (work / 'real').mkdir()
        mage('init', 'real/shop')
        (work / 'shop_link').symlink_to(work / 'real' / 'shop')

        mage('run', 'shop_link', 'example_pipeline')
        mage('run', str(work / 'real' / 'shop'), 'example_pipeline')

        # One project, one data folder: the run through the link wrote data/shop_link/
        # (its own database) and the real folder showed none of its runs.
        self.assertFalse((work / 'data' / 'shop_link').exists())
        self.assertEqual(count(work / 'data' / 'shop' / 'mage-ai.db', 'pipeline_run'), 2)
        with closing(sqlite3.connect(work / 'data' / 'shop' / 'mage-ai.db')) as connection:
            paths = {row[0] for row in connection.execute(
                'SELECT DISTINCT repo_path FROM pipeline_schedule')}
        self.assertEqual(paths, {str((work / 'real' / 'shop').resolve())})


class LinkedDataFolderTest(unittest.TestCase):
    def setUp(self):
        self.work = Path(tempfile.mkdtemp(prefix='linked_data_'))
        self.addCleanup(shutil.rmtree, self.work, True)
        (self.work / 'real' / 'shop').mkdir(parents=True)
        self.link = self.work / 'shop_link'
        self.link.symlink_to(self.work / 'real' / 'shop')
        self.data = self.work / 'data'
        environ = patch.dict(os.environ, {'MAGE_DATA_DIR': str(self.data)})
        environ.start()
        self.addCleanup(environ.stop)
        previous = os.environ.get('MAGE_REPO_PATH')
        self.addCleanup(repo.set_repo_path, previous or os.getcwd())

    def test_the_path_is_resolved(self):
        repo.set_repo_path(str(self.link))
        self.assertEqual(repo.get_repo_path(), str((self.work / 'real' / 'shop').resolve()))
        self.assertEqual(repo.get_variables_dir(), str(self.data / 'shop'))

    def test_the_folder_kept_under_the_links_name_is_adopted(self):
        old = self.data / 'shop_link'
        old.mkdir(parents=True)
        (old / 'mage-ai.db').write_text('runs')

        repo.set_repo_path(str(self.link))

        self.assertEqual((self.data / 'shop' / 'mage-ai.db').read_text(), 'runs')
        # An older MageML opened through the link still finds the same folder.
        self.assertTrue(old.is_symlink())
        self.assertEqual((old / 'mage-ai.db').read_text(), 'runs')

    def test_two_folders_with_data_are_both_kept(self):
        for name in ('shop_link', 'shop'):
            (self.data / name).mkdir(parents=True)
            (self.data / name / 'mage-ai.db').write_text(name)

        with self.assertLogs('mage_ai.settings.repo', 'WARNING') as logs:
            repo.set_repo_path(str(self.link))

        self.assertEqual((self.data / 'shop' / 'mage-ai.db').read_text(), 'shop')
        self.assertEqual((self.data / 'shop_link' / 'mage-ai.db').read_text(), 'shop_link')
        self.assertIn(str(self.data / 'shop_link'), '\n'.join(logs.output))


class StoredPathsTest(DBTestCase):
    def test_paths_stored_through_a_link_are_resolved(self):
        real = os.path.realpath(self.repo_path)
        link = os.path.join(tempfile.mkdtemp(prefix='linked_rows_'), 'project_link')
        self.addCleanup(shutil.rmtree, os.path.dirname(link), True)
        os.symlink(real, link)
        elsewhere = tempfile.mkdtemp(prefix='other_project_')
        self.addCleanup(shutil.rmtree, elsewhere, True)

        through_link = PipelineSchedule.create(name='linked', pipeline_uuid='p', repo_path=link)
        nested = PipelineSchedule.create(name='nested', pipeline_uuid='p',
                                         repo_path=os.path.join(link, 'sub'))
        other = PipelineSchedule.create(name='other', pipeline_uuid='p', repo_path=elsewhere)
        job = GenericJob.create(job_type=GenericJob.JobType.CANCEL_PIPELINE_RUN, repo_path=link)

        adopt_resolved_repo_paths(real)
        db_connection.session.expire_all()

        self.assertEqual(PipelineSchedule.get_by_id(through_link.id).repo_path, real)
        self.assertEqual(PipelineSchedule.get_by_id(nested.id).repo_path,
                         os.path.join(real, 'sub'))
        self.assertEqual(PipelineSchedule.get_by_id(other.id).repo_path, elsewhere)
        self.assertEqual(GenericJob.get_by_id(job.id).repo_path, real)
