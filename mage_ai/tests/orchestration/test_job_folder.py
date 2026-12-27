import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from mage_ai.orchestration import pipeline_scheduler_original as scheduler
from mage_ai.server import websocket_server
from mage_ai.settings.repo import get_variables_dir, in_project_folder


class Reached(Exception):
    pass


class JobFolderTest(unittest.TestCase):
    """
    A relative path in a block starts at the project. Jobs ran where the server was started:
    with `mage start demo`, and in the Docker image, the folder above the project.
    """

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.project = Path(folder.name).resolve() / 'demo'
        self.project.mkdir()
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(self.project.parent)

    def folder_of(self, job, patched, *args):
        seen = []

        def stop(*_args, **_kwargs):
            seen.append(Path.cwd())
            raise Reached

        with patch('mage_ai.settings.repo.get_repo_path', return_value=str(self.project)), \
                patch(patched, side_effect=stop), self.assertRaises(Reached):
            job(*args)
        self.assertEqual(Path.cwd(), self.project.parent)
        return seen[0]

    def test_every_job_that_runs_blocks_starts_in_the_project(self):
        first_call = 'mage_ai.orchestration.pipeline_scheduler_original.PipelineRun.get_by_id'
        for job, args in (
            (scheduler.run_block, (1, 1, {}, {})),
            (scheduler.run_stage, (1, [], {}, {})),
            (scheduler.run_pipeline, (1, {}, {})),
            (scheduler.run_integration_stream, ({}, set(), {}, {}, 1, {})),
        ):
            with self.subTest(job.__name__):
                self.assertEqual(self.folder_of(job, first_call, *args), self.project)

    def test_the_editors_run_of_a_pipeline_starts_in_the_project(self):
        class Pipeline:
            uuid = 'orders'

        self.assertEqual(
            self.folder_of(websocket_server.run_pipeline, 'builtins.dict',
                           Pipeline(), None, {}, None),
            self.project,
        )

    def test_a_missing_project_changes_nothing(self):
        with in_project_folder(str(self.project / 'missing')):
            self.assertEqual(Path.cwd(), self.project.parent)

    def test_a_relative_data_folder_is_the_projects_wherever_a_command_starts(self):
        with patch.dict(os.environ, MAGE_PROJECT_DATA_DIR='shared'), \
                patch('mage_ai.settings.repo.base_repo_path', return_value=str(self.project)):
            self.assertEqual(get_variables_dir(str(self.project)), str(self.project / 'shared'))
