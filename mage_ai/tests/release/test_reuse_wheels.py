"""
A native package's published wheels reused by a release (scripts/release/reuse_wheels.py):
only when every platform's wheel of its current version is in the manifest.
"""
import importlib.util
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[3] / 'scripts' / 'release' / 'reuse_wheels.py'
spec = importlib.util.spec_from_file_location('reuse_wheels', SCRIPT)
reuse_wheels = importlib.util.module_from_spec(spec)
spec.loader.exec_module(reuse_wheels)


def artifact(project, version, tag):
    name = project.replace('-', '_')
    return dict(project=project, version=version, filename=f'{name}-{version}-{tag}.whl',
                tags=[tag], sha256='0' * 64, url=f'https://example.com/{name}-{tag}.whl',
                tag='v0.5.0')


class ReuseWheelsTest(unittest.TestCase):
    def root(self, engine='0.2.2'):
        root = Path(tempfile.mkdtemp())
        for project, path in reuse_wheels.NATIVE.items():
            (root / path).parent.mkdir(parents=True, exist_ok=True)
            version = engine if project == 'mageml-engine' else '0.2.3'
            (root / path).write_text(f'[project]\nname = "{project}"\nversion = "{version}"\n')
        return root

    def test_every_platform_of_the_current_version_must_be_published(self):
        tags = ['py3-none-manylinux_2_28_x86_64', 'py3-none-manylinux_2_28_aarch64',
                'py3-none-macosx_12_0_arm64']
        manifest = dict(artifacts=[artifact('mageml-engine', '0.2.2', t) for t in tags])
        root = self.root()
        self.assertTrue(reuse_wheels.reusable(manifest, 'mageml-engine', root))
        # A new version is built.
        self.assertFalse(reuse_wheels.reusable(manifest, 'mageml-engine', self.root('0.2.3')))
        # A platform missing is built.
        manifest['artifacts'].pop()
        self.assertFalse(reuse_wheels.reusable(manifest, 'mageml-engine', root))
        self.assertFalse(reuse_wheels.reusable(manifest, 'column-atlas-native', root))

    def test_a_wheel_is_found_by_its_platform_tag(self):
        manifest = dict(artifacts=[
            artifact('column-atlas-native', '0.2.3', 'cp312-abi3-macosx_12_0_arm64'),
            artifact('column-atlas-native', '0.2.3', 'cp312-abi3-manylinux_2_28_aarch64'),
        ])
        found = reuse_wheels.wheel(manifest, 'column-atlas-native', '0.2.3', 'macos-arm64')
        self.assertIn('macosx', found['filename'])
        found = reuse_wheels.wheel(manifest, 'column-atlas-native', '0.2.3', 'linux-aarch64')
        self.assertIn('aarch64', found['filename'])
        self.assertIsNone(
            reuse_wheels.wheel(manifest, 'column-atlas-native', '0.2.3', 'linux-x86_64'))
