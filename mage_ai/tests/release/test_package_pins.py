"""
mage-ml and mage-integrations pin MageML's own packages to the versions in this repository.
A pin left behind after a version bump (I-853: two extras still asked for
mage-integrations 0.2.2 next to 0.2.3) makes the extras unresolvable together, or installs
an older package without what the release needs.
"""
import tomllib
import unittest
from pathlib import Path

from packaging.requirements import Requirement

ROOT = Path(__file__).resolve().parents[3]
PACKAGES = {
    'mage-integrations': 'mage_integrations/pyproject.toml',
    'mageml-engine': 'packages/mageml-engine/pyproject.toml',
    'column-atlas-native': 'rust/column_atlas/pyproject.toml',
    'mageml-singer-python': 'vendor/singer-python/pyproject.toml',
}


def project(path: str) -> dict:
    return tomllib.loads((ROOT / path).read_text())['project']


def requirements(meta: dict):
    yield from meta.get('dependencies', [])
    for extra in meta.get('optional-dependencies', {}).values():
        yield from extra


class PackagePinsTest(unittest.TestCase):
    def test_every_pin_of_our_packages_names_the_version_here(self):
        versions = {name: project(path)['version'] for name, path in PACKAGES.items()}
        wrong = []
        for path in ['pyproject.toml', *PACKAGES.values()]:
            for text in requirements(project(path)):
                requirement = Requirement(text)
                version = versions.get(requirement.name)
                if version is None:
                    continue
                if not requirement.specifier.contains(version, prereleases=True):
                    wrong.append(f'{path}: {text} (here {version})')
                exact = [s for s in requirement.specifier if s.operator == '==']
                if exact and exact[0].version != version:
                    wrong.append(f'{path}: {text} pins another version than {version}')
        self.assertEqual(wrong, [])
