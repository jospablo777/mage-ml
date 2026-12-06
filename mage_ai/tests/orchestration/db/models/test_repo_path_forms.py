"""
A trigger stored under one form of the project's path was not found under the other: macOS
reports /var/... as /private/var/..., a server whose process saw the project under one form
stored new triggers under it, and the scheduler, looking under the other, never ran them
(I-888). The repo queries match both forms.
"""
import os
import tempfile
from unittest.mock import patch

from mage_ai.orchestration.db.models.schedules import (
    GenericJob,
    PipelineSchedule,
    repo_path_forms,
)
from mage_ai.tests.base_test import DBTestCase


class RepoPathFormsTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.folder = tempfile.mkdtemp()
        self.real = os.path.realpath(os.path.join(self.folder, 'project'))
        os.makedirs(self.real)
        self.link = os.path.join(self.folder, 'link')
        os.symlink(self.real, self.link)

    def test_both_forms_of_the_path(self):
        self.assertEqual(repo_path_forms(self.link), [self.link, self.real])
        self.assertEqual(repo_path_forms(self.real), [self.real])
        self.assertEqual(repo_path_forms(None), [None])

    def test_a_trigger_stored_under_the_resolved_path_is_found(self):
        schedule = PipelineSchedule.create(
            name='resolved', pipeline_uuid='p', repo_path=self.real)
        plain = PipelineSchedule.create(
            name='plain', pipeline_uuid='p', repo_path=self.link)
        other = PipelineSchedule.create(
            name='other', pipeline_uuid='p', repo_path='/somewhere/else')
        with patch('mage_ai.orchestration.db.models.schedules.get_repo_path',
                   return_value=self.link), \
                patch('mage_ai.orchestration.db.models.schedules.project_platform_activated',
                      return_value=False):
            found = {s.id for s in PipelineSchedule.repo_query.all()}
            jobs = GenericJob.repo_query.all()
        self.assertIn(schedule.id, found)
        self.assertIn(plain.id, found)
        self.assertNotIn(other.id, found)
        self.assertIsInstance(jobs, list)
