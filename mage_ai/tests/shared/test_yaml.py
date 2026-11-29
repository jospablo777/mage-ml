import io
import unittest
from datetime import date

from yaml.constructor import ConstructorError

from mage_ai.shared.yaml import load_yaml


class YamlTest(unittest.TestCase):
    def test_loads_configuration_from_stream(self):
        data = io.StringIO('name: pipeline\nenabled: true\nstarted: 2026-09-10\n')

        self.assertEqual(load_yaml(data), {
            'name': 'pipeline',
            'enabled': True,
            'started': date(2026, 9, 10),
        })

    def test_rejects_python_objects(self):
        for data in [
            '!!python/object/apply:builtins.str [42]',
            '!!python/name:builtins.eval',
            '!!python/object:builtins.object {}',
        ]:
            with self.subTest(data=data), self.assertRaises(ConstructorError):
                load_yaml(data)

    def test_preserves_yaml_aliases(self):
        self.assertEqual(load_yaml('default: &value [1, 2]\ncopy: *value'), {
            'default': [1, 2],
            'copy': [1, 2],
        })


class PipelineConfigsTest(unittest.TestCase):
    def test_each_metadata_file_is_parsed_once_until_it_changes(self):
        import os
        import tempfile
        from pathlib import Path
        from unittest.mock import patch

        from mage_ai.shared import yaml as shared_yaml

        root = Path(tempfile.mkdtemp())
        for name in ('a', 'b'):
            (root / 'pipelines' / name).mkdir(parents=True)
            (root / 'pipelines' / name / 'metadata.yaml').write_text(f'name: {name}\n')
        (root / 'pipelines' / 'broken').mkdir()
        (root / 'pipelines' / 'broken' / 'metadata.yaml').write_text('name: [\n')

        with patch.object(shared_yaml, 'load_yaml', wraps=shared_yaml.load_yaml) as load:
            first = shared_yaml.pipeline_configs(str(root))
            again = shared_yaml.pipeline_configs(str(root))
            self.assertEqual(first, [('a', {'name': 'a'}), ('b', {'name': 'b'})])
            self.assertEqual(again, first)
            # Three files read once each; the broken one is read again, as it may be fixed.
            self.assertEqual(load.call_count, 4)

            changed = root / 'pipelines' / 'b' / 'metadata.yaml'
            changed.write_text('name: b2\n')
            os.utime(changed, ns=(1, 1))
            self.assertEqual(shared_yaml.pipeline_configs(str(root))[1], ('b', {'name': 'b2'}))
        self.assertEqual(shared_yaml.pipeline_configs(str(root / 'missing')), [])
