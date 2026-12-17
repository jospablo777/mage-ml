"""
The packages mage-ml's build finds (pyproject.toml, tool.setuptools.packages.find): with
namespace packages every folder was a package, so the engine's cargo build folder was walked
and its temporary folders listed; one gone by the time setuptools copied it failed the
editable install ("package directory ... target/release/deps/rmeta... does not exist").
"""
import tempfile
import tomllib
import unittest
from pathlib import Path

from setuptools import find_namespace_packages

ROOT = Path(__file__).resolve().parents[2]


class PackageDiscoveryTest(unittest.TestCase):
    def test_the_engine_build_folder_is_not_a_package(self):
        found = tomllib.loads((ROOT / 'pyproject.toml').read_text())['tool']['setuptools'][
            'packages']['find']
        with tempfile.TemporaryDirectory() as folder:
            for path in ('mage_ai/cli', 'mage_ai/pipeline_services/service/src',
                         'mage_ai/pipeline_services/service/target/release/deps/rmeta1',
                         'mage_ai/frontend/components'):
                Path(folder, path).mkdir(parents=True)
            packages = find_namespace_packages(
                where=folder, include=found['include'], exclude=found['exclude'])
        self.assertIn('mage_ai.cli', packages)
        self.assertIn('mage_ai.pipeline_services.service.src', packages)
        self.assertFalse([p for p in packages if '.target' in p or 'frontend' in p], packages)
