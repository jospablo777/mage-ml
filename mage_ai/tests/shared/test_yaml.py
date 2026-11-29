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
        import time
        from pathlib import Path
        from unittest.mock import patch

        from mage_ai.shared import yaml as shared_yaml

        root = Path(tempfile.mkdtemp())
        for name in ('a', 'b'):
            (root / 'pipelines' / name).mkdir(parents=True)
            (root / 'pipelines' / name / 'metadata.yaml').write_text(f'name: {name}\n')
        (root / 'pipelines' / 'broken').mkdir()
        (root / 'pipelines' / 'broken' / 'metadata.yaml').write_text('name: [\n')
        # Written a minute ago: a file changed in the last moments is read again each time.
        old = time.time_ns() - 60_000_000_000
        for metadata in root.glob('pipelines/*/metadata.yaml'):
            os.utime(metadata, ns=(old, old))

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

    def test_a_write_that_keeps_the_time_and_size_is_seen_while_it_is_recent(self):
        # A file system that keeps times to the second: a second write of the same size in
        # that second leaves the time and the size as they were.
        import os
        import tempfile
        import time
        from pathlib import Path

        from mage_ai.shared import yaml as shared_yaml

        root = Path(tempfile.mkdtemp())
        metadata = root / 'pipelines' / 'a' / 'metadata.yaml'
        metadata.parent.mkdir(parents=True)
        second = (time.time_ns() // 1_000_000_000) * 1_000_000_000
        metadata.write_text('worker: a\n')
        os.utime(metadata, ns=(second, second))
        self.assertEqual(shared_yaml.pipeline_configs(str(root)), [('a', {'worker': 'a'})])
        metadata.write_text('worker: b\n')
        os.utime(metadata, ns=(second, second))
        self.assertEqual(shared_yaml.pipeline_configs(str(root)), [('a', {'worker': 'b'})])
