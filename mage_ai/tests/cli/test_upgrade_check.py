"""`mage upgrade-check` (mage_ai/cli/system.py, CLI4): the installed version against the
latest release, with an exit code a script can act on; no network is used here."""
import json
from unittest.mock import AsyncMock, patch

from typer.testing import CliRunner

from mage_ai.cli.main import app
from mage_ai.server.constants import VERSION
from mage_ai.tests.base_test import TestCase


class UpgradeCheckTest(TestCase):
    def check(self, latest, *args):
        with patch('mage_ai.server.version_check.fetch_published_version',
                   AsyncMock(return_value=latest)):
            return CliRunner().invoke(app, ['upgrade-check', *args])

    def test_up_to_date_newer_and_unreachable(self):
        same = self.check(VERSION)
        self.assertEqual(same.exit_code, 0, same.output)
        self.assertIn(f'MageML {VERSION} is the newest release.', same.output)

        newer = self.check('999.0.0')
        self.assertEqual(newer.exit_code, 1, newer.output)
        self.assertIn(f'MageML 999.0.0 is out; this is {VERSION}.', newer.output)
        self.assertIn('uv pip install --upgrade mage-ml', newer.output)
        self.assertIn('/releases/tag/v999.0.0', newer.output)

        older = self.check('0.0.1')
        self.assertEqual(older.exit_code, 0, older.output)

        offline = self.check(None)
        self.assertEqual(offline.exit_code, 3, offline.output)
        self.assertIn('could not be read', offline.output)

    def test_json(self):
        answer = self.check('999.0.0', '--json')
        self.assertEqual(answer.exit_code, 1)
        self.assertEqual(json.loads(answer.output), dict(
            installed=VERSION, latest='999.0.0', newer=True,
            release_notes='https://github.com/jospablo777/mage-ml/releases/tag/v999.0.0'))
