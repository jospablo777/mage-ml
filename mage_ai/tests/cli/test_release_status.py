import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from typer.testing import CliRunner

from mage_ai.cli.main import app
from mage_ai.orchestration import releases

try:
    import mlflow
except ImportError:  # pragma: no cover
    mlflow = None


@unittest.skipIf(mlflow is None, 'needs mlflow')
class ReleaseStatusTest(unittest.TestCase):
    """
    With promotions in the project's log and an MLflow that knows no champion, the command
    printed "champion is version none" and no hint that it read another MLflow (F-39).
    """

    def status(self, champion, promoted):
        with tempfile.TemporaryDirectory() as folder:
            Path(folder, 'metadata.yaml').write_text('project_type: standalone\n')
            Path(folder, 'releases').mkdir()
            Path(folder, 'releases', 'sales.yaml').write_text(
                'alias: champion\nrules:\n  - metric: auc\n    min: 0.6\n')
            if promoted:
                releases._append_log(folder, 'sales', dict(
                    at='2026-12-01T00:00:00', action='promote', version='3', previous=None,
                    actor='ana'))
            with patch.dict(os.environ), \
                    patch.object(releases, '_client'), \
                    patch.object(releases, 'champion_of', return_value=champion), \
                    patch('mage_ai.settings.repo.set_repo_path'), \
                    patch('mlflow.get_tracking_uri',
                          return_value='https://reader:hidden@tracking.example/x'):
                result = CliRunner().invoke(app, ['release-status', folder, 'sales'])
        self.assertEqual(result.exit_code, 0, result.output)
        return result.output

    def test_it_says_which_mlflow_has_no_champion(self):
        output = self.status(None, promoted=True)
        self.assertIn('tracking.example', output)
        self.assertIn('mlflow.tracking_uri', output)
        self.assertNotIn('hidden', output)

    def test_nothing_more_with_a_champion_or_before_the_first_promotion(self):
        for champion, promoted in ((SimpleNamespace(version='3'), True), (None, False)):
            with self.subTest(promoted=promoted):
                self.assertNotIn('tracking.example', self.status(champion, promoted))
