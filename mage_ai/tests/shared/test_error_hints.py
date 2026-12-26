"""Errors that name the failed block and say what to do."""
import os
import sys
import tempfile
import textwrap
import traceback
from pathlib import Path

from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.shared import error_hints
from mage_ai.tests.base_test import DBTestCase, TestCase


class HintTest(TestCase):
    def test_a_missing_module_names_the_package_to_install(self):
        error = ModuleNotFoundError("No module named 'sklearn'", name='sklearn')
        hint = error_hints.hint_for(error)
        self.assertIn('scikit-learn is not installed', hint)
        self.assertIn('uv pip install --python', hint)
        self.assertIn('requirements.txt', hint)

    def test_a_library_of_a_mageml_extra_names_the_extra_with_mageml_pinned(self):
        # duckdb without mage-ml[duckdb] (a plain `pip install mage-ml` in a container):
        # installing duckdb alone skips MageML's constraints, and an unpinned
        # mage-ml[duckdb] could change MageML's version.
        from importlib.metadata import version

        hint = error_hints.hint_for(ModuleNotFoundError("No module named 'duckdb'",
                                                        name='duckdb'))
        self.assertIn('comes with MageML\'s "duckdb" extra', hint)
        self.assertIn(f"'mage-ml[duckdb]=={version('mage-ml')}'", hint)
        self.assertIn(sys.executable, hint)

    def test_the_extra_is_found_from_the_import_name(self):
        for module, extra in (
            ('psycopg2', 'postgres'),
            ('snowflake.connector.pandas_tools', 'snowflake'),
            ('google.cloud.bigquery', 'bigquery'),
            ('clickhouse_connect', 'clickhouse'),
        ):
            with self.subTest(module=module):
                self.assertEqual(
                    error_hints.mageml_extra(error_hints.package_for(module)), extra)
        # Not from an extra: the general install hint, and never the `all` extra.
        self.assertIsNone(error_hints.mageml_extra('nosuchlib'))
        self.assertNotIn('all', {
            e for extras in error_hints._extras_by_package().values() for e in extras})

    def test_the_install_command_quotes_an_interpreter_path_with_spaces(self):
        executable = sys.executable
        sys.executable = '/opt/My Env/bin/python'
        try:
            hint = error_hints.hint_for(ModuleNotFoundError('x', name='polars_ds'))
        finally:
            sys.executable = executable
        self.assertIn("--python '/opt/My Env/bin/python' polars-ds", hint)

    def test_a_project_named_like_another_module_is_explained(self):
        """
        A project folder named test, json or email: `from test.utils import x` found
        Python's module of that name, and the hint said to install a package named test.
        """
        import json

        error = ModuleNotFoundError("No module named 'json.utils'", name='json.utils')
        hint = error_hints.hint_for(error, repo_path='/srv/projects/json')
        self.assertNotIn('uv pip install', hint)
        self.assertIn('The project folder json has the name of', hint)
        self.assertIn(os.path.dirname(json.__file__), hint)
        self.assertIn('Rename the project folder', hint)

    def test_the_projects_own_name_is_not_offered_as_a_package(self):
        with tempfile.TemporaryDirectory() as folder:
            project = os.path.join(folder, 'corner_shop')
            os.mkdir(project)
            for name in ('corner_shop', 'corner_shop.utils'):
                hint = error_hints.hint_for(
                    ModuleNotFoundError(f"No module named '{name}'", name=name), project)
                self.assertIn('corner_shop is this project', hint)
                self.assertNotIn('uv pip install', hint)

    def test_a_missing_submodule_of_an_installed_package_is_not_an_install(self):
        hint = error_hints.hint_for(
            ModuleNotFoundError("No module named 'pandas.nope'", name='pandas.nope'),
            repo_path='/srv/projects/shop',
        )
        self.assertNotIn('uv pip install', hint)
        self.assertIn('pandas is installed but has no module pandas.nope', hint)
        self.assertIn('uv pip show pandas', hint)

    def test_a_project_folder_wins_over_another_module_of_its_name(self):
        # With some module named utils on the path, a project's utils folder got "utils is
        # installed but has no module utils.io", which sent users to the wrong code.
        import importlib
        import sys
        import tempfile

        with tempfile.TemporaryDirectory() as other, \
                tempfile.TemporaryDirectory() as project:
            os.makedirs(os.path.join(other, 'utils'))
            Path(other, 'utils', '__init__.py').write_text('')
            os.makedirs(os.path.join(project, 'utils'))
            sys.path.insert(0, other)
            importlib.invalidate_caches()
            try:
                hint = error_hints.hint_for(
                    ModuleNotFoundError("No module named 'utils.io'", name='utils.io'),
                    project,
                )
            finally:
                sys.path.remove(other)
                sys.modules.pop('utils', None)
            self.assertIn('utils is a folder in the project', hint)
            self.assertIn(f'another module named utils first, at {other}', hint)
            self.assertNotIn('is installed but has no module', hint)

    def test_a_project_folder_is_never_offered_as_a_package_to_install(self):
        # The hint told users to install the PyPI package named like a project folder,
        # someone else's code (I-105).
        import tempfile

        with tempfile.TemporaryDirectory() as project:
            os.makedirs(os.path.join(project, 'utils'))
            Path(project, 'helpers.py').write_text('')
            hint = error_hints.hint_for(
                ModuleNotFoundError("No module named 'utils'", name='utils.io'), project,
            )
            self.assertIn('utils is a folder in the project', hint)
            self.assertIn(f'from {os.path.basename(project)}.utils.io import', hint)
            self.assertIn('Do not install a package named utils', hint)
            self.assertNotIn('uv pip install --python', hint)
            hint = error_hints.hint_for(ModuleNotFoundError('x', name='helpers'), project)
            self.assertIn('helpers is a module in the project', hint)
            hint = error_hints.hint_for(ModuleNotFoundError('x', name='polars_ds'), project)
            self.assertIn('If polars-ds is the PyPI package you mean', hint)

    def test_mageml_modules_get_no_install_hint(self):
        self.assertIsNone(error_hints.hint_for(ModuleNotFoundError('x', name='mage_ai.nope')))

    def test_common_errors_have_hints(self):
        self.assertIn('version', error_hints.hint_for(
            ImportError("cannot import name 'thing' from 'pandas'", name='pandas'),
        ))
        self.assertIn('memory', error_hints.hint_for(MemoryError()))
        import errno

        full = OSError(errno.ENOSPC, 'No space left on device', '/data/output_0.parquet')
        self.assertIn('The disk is full (/data/output_0.parquet)', error_hints.hint_for(full))
        self.assertIn('mage clean-cached-variables', error_hints.hint_for(full))
        self.assertIn('get_repo_path', error_hints.hint_for(
            FileNotFoundError(2, 'No such file or directory', 'data/orders.csv'),
        ))
        self.assertIsNone(error_hints.hint_for(
            FileNotFoundError(2, 'No such file or directory', '/abs/orders.csv'),
        ))

        class OperationalError(Exception):
            pass

        self.assertIn('io_config.yaml', error_hints.hint_for(
            OperationalError('could not connect to server: Connection refused'),
        ))
        self.assertIsNone(error_hints.hint_for(ValueError('bad value')))

    def test_a_block_error_is_annotated_once(self):
        class FakeBlock:
            uuid = 'load'
            file_path = '/project/data_loaders/load.py'
            repo_path = '/project'

        error = ModuleNotFoundError('x', name='sklearn')
        error_hints.annotate_block_error(error, FakeBlock())
        error_hints.annotate_block_error(error, FakeBlock())
        self.assertEqual(error.__notes__[0], 'Block load (data_loaders/load.py) failed.')
        self.assertEqual(len(error.__notes__), 2)

    def test_a_block_whose_path_fails_keeps_its_own_error(self):
        class BrokenPathBlock:
            uuid = 'dbt/shop/models/orders'
            repo_path = '/project'

            @property
            def file_path(self):
                raise TypeError('expected str, bytes or os.PathLike object, not NoneType')

        error = ValueError('the real error')
        self.assertIs(error_hints.annotate_block_error(error, BrokenPathBlock()), error)
        self.assertEqual(error.__notes__, ['Block dbt/shop/models/orders failed.'])

    def test_exit_codes_name_their_usual_cause(self):
        self.assertIn('out of memory', error_hints.describe_exit(-9))
        self.assertIn('out of memory', error_hints.describe_exit(137, 'Rscript'))
        self.assertTrue(error_hints.describe_exit(137, 'Rscript').startswith('Rscript was'))
        self.assertIn('segmentation fault', error_hints.describe_exit(-11))
        self.assertEqual(error_hints.describe_exit(-15), 'the process was stopped (SIGTERM)')
        self.assertEqual(error_hints.describe_exit(-6), 'the process was stopped by SIGABRT')
        self.assertEqual(error_hints.describe_exit(2), 'the process exited with code 2')

class BlockErrorTest(DBTestCase):
    def test_a_failed_block_names_its_file_line_and_the_fix(self):
        pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        block = Block.create(
            f'{pipeline.uuid}_load', 'data_loader', self.repo_path, pipeline=pipeline,
        )
        Path(block.file_path).write_text(textwrap.dedent('''
            @data_loader
            def load(*args, **kwargs):
                import package_that_is_not_installed
                return 1
        '''))
        block = Pipeline.get(pipeline.uuid, repo_path=self.repo_path).get_block(block.uuid)

        # assertRaises drops the traceback, which is what this test reads.
        try:
            block.execute_sync()
        except ModuleNotFoundError as error:
            text = ''.join(traceback.format_exception(error))
        else:
            self.fail('the block did not fail')
        self.assertIn(f'File "{block.file_path}", line 4, in load', text)
        self.assertIn('import package_that_is_not_installed', text)
        relative = os.path.relpath(block.file_path, self.repo_path)
        self.assertIn(f'Block {block.uuid} ({relative}) failed.', text)
        self.assertIn('package-that-is-not-installed is not installed', text)


class FullDiskHintTest(TestCase):
    def test_a_full_disk_without_a_file_name_names_the_data_folder_and_its_free_space(self):
        """
        L-281: a write that fails on a full disk carries no file name, so the hint said only
        "under MAGE_DATA_DIR". It now names the folder the outputs go to and its free space.
        """
        import errno
        import os
        import tempfile
        from unittest.mock import patch

        from mage_ai.shared.error_hints import hint_for

        data = tempfile.mkdtemp()
        repo_path = tempfile.mkdtemp()
        with patch.dict(os.environ, {'MAGE_DATA_DIR': data}):
            hint = hint_for(OSError(errno.ENOSPC, 'No space left on device'), repo_path)
        self.assertIn(data, hint)
        self.assertIn('free', hint)
