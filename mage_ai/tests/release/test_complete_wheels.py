"""
A release with a wheel missing is refused (scripts/release/complete_wheels.py): GitHub cancels
the macOS builds when it has no runner, and 0.9.9's dry run went on without them.
"""
import importlib.util
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / 'scripts' / 'release' / 'complete_wheels.py'
spec = importlib.util.spec_from_file_location('complete_wheels', SCRIPT)
complete_wheels = importlib.util.module_from_spec(spec)
spec.loader.exec_module(complete_wheels)

WHEELS = [
    f'{package}-0.2.1-py3-none-{tag}.whl'
    for package in ('column_atlas_native', 'mageml_cli', 'mageml_engine')
    for tag in ('macosx_12_0_arm64', 'manylinux_2_28_aarch64', 'manylinux_2_28_x86_64')
] + [f'{package}-1.0.0-py3-none-any.whl'
     for package in ('mage_integrations', 'mage_ml', 'mageml_singer_python')]


class CompleteWheelsTest(unittest.TestCase):
    def test_a_full_set_is_complete(self):
        self.assertEqual(complete_wheels.missing(WHEELS), [])

    def test_each_wheel_left_out_is_named(self):
        for wheel in WHEELS:
            with self.subTest(wheel=wheel):
                gaps = complete_wheels.missing([w for w in WHEELS if w != wheel])
                self.assertEqual(len(gaps), 1)
                self.assertTrue(gaps[0].startswith(wheel.split('-')[0]), gaps)

    def test_the_cancelled_macos_builds_are_named(self):
        left = [w for w in WHEELS if 'macosx' not in w or 'column_atlas' in w]
        self.assertEqual(complete_wheels.missing(left),
                         ['mageml_cli macos-arm64', 'mageml_engine macos-arm64'])
