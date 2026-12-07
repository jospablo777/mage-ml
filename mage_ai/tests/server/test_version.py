"""
The version the server reports (the header, the update check, archives and exported
services): MageML's own, never a constant left behind. 0.7.0 shipped saying 0.6.0.
"""
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch

from mage_ai.server import constants

PYPROJECT = Path(__file__).resolve().parents[3] / 'pyproject.toml'


class VersionTest(unittest.TestCase):
    def test_the_version_is_the_packages(self):
        expected = tomllib.loads(PYPROJECT.read_text())['project']['version']
        self.assertEqual(constants.VERSION, expected)

    def test_an_installed_package_reports_its_metadata(self):
        # Installed from a wheel, there is no pyproject.toml beside the package.
        with patch('pathlib.Path.read_text', side_effect=FileNotFoundError), \
                patch('importlib.metadata.version', return_value='9.9.9'):
            self.assertEqual(constants._version(), '9.9.9')

    def test_without_either_it_says_so_instead_of_a_wrong_version(self):
        from importlib.metadata import PackageNotFoundError

        with patch('pathlib.Path.read_text', side_effect=FileNotFoundError), \
                patch('importlib.metadata.version', side_effect=PackageNotFoundError):
            self.assertEqual(constants._version(), '0.0.0')


if __name__ == '__main__':
    unittest.main()
