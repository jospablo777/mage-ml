"""
A block can import its decorators from MageML without a check for the ones it was given
(I-1120): the block then had "no decorated functions", and an imported @test never ran.
"""
import sys
import textwrap
from pathlib import Path

from mage_ai.data_preparation import decorators
from mage_ai.data_preparation.executors.pipeline_executor import PipelineExecutor
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.tests.base_test import DBTestCase, TestCase


def _run(code: str, *names: str, **namespace) -> dict:
    """Runs code as a block's, with these decorators, and returns what each one got."""
    found = {name: [] for name in names}
    namespace.update(
        (name, decorators.collect_decorated_objs(functions)) for name, functions in found.items())
    decorators.run(textwrap.dedent(code), namespace)
    return {name: [f.__name__ for f in functions] for name, functions in found.items()}


class ImportedDecoratorsTest(TestCase):
    def test_an_imported_decorator_hands_over_to_the_one_the_block_was_given(self):
        for imported in (
            'from mage_ai.data_preparation.decorators import test, transformer',
            'from mage_ai.data_preparation.decorators import *',
            "if 'transformer' in globals():\n"
            '    from mage_ai.data_preparation.decorators import test, transformer',
        ):
            with self.subTest(imported):
                self.assertEqual(_run(f'''
{imported}

@transformer
def clean(df):
    return df

@test
def not_empty(output):
    assert output
''', 'transformer', 'test'), dict(transformer=['clean'], test=['not_empty']))

    def test_a_decorator_imported_with_its_module_or_another_name(self):
        self.assertEqual(_run('''
            from mage_ai.data_preparation import decorators
            from mage_ai.data_preparation.decorators import transformer as step

            @step
            def clean(df):
                return df

            @decorators.test
            def not_empty(output):
                assert output
        ''', 'transformer', 'test'), dict(transformer=['clean'], test=['not_empty']))

    def test_a_decorator_with_arguments(self):
        calls = []

        def callback(status):
            return lambda function: calls.append((status, function.__name__))

        decorators.run(textwrap.dedent('''
            from mage_ai.data_preparation.decorators import callback

            @callback('failure')
            def tell(**kwargs):
                pass
        '''), dict(callback=callback))
        self.assertEqual(calls, [('failure', 'tell')])

    def test_what_a_module_the_block_imports_decorates_is_not_the_blocks(self):
        folder = Path(self.enterContext(_folder()))
        (folder / 'shared_steps_i1120.py').write_text(textwrap.dedent('''
            from mage_ai.data_preparation.decorators import transformer

            @transformer
            def shared(df):
                return df
        '''))
        self.addCleanup(sys.modules.pop, 'shared_steps_i1120', None)
        self.assertEqual(_run('''
            from shared_steps_i1120 import shared
            from mage_ai.data_preparation.decorators import transformer

            @transformer
            def clean(df):
                return shared(df)
        ''', 'transformer'), dict(transformer=['clean']))

    def test_without_a_run_a_decorator_returns_the_function(self):
        def function():
            return 1

        self.assertIs(decorators.transformer(function), function)
        self.assertIs(decorators.callback('failure')(function), function)

    def test_a_decorator_the_block_was_not_given_returns_the_function(self):
        self.assertEqual(_run('''
            from mage_ai.data_preparation.decorators import data_loader, transformer

            @data_loader
            def other():
                return 1

            @transformer
            def clean(df):
                return other()
        ''', 'transformer'), dict(transformer=['clean']))

    def test_the_decorators_of_a_block_that_failed_do_not_reach_the_next(self):
        with self.assertRaises(ZeroDivisionError):
            _run('1 / 0', 'transformer')
        self.assertIsNone(decorators._loading.get())


def _folder():
    """A temporary folder that Python imports from."""
    import contextlib
    import tempfile

    @contextlib.contextmanager
    def folder():
        with tempfile.TemporaryDirectory() as path:
            sys.path.insert(0, path)
            try:
                yield path
            finally:
                sys.path.remove(path)

    return folder()


class RunTest(DBTestCase):
    def run_block(self, code: str, **configuration):
        name = self._testMethodName
        pipeline = Pipeline.create(name, repo_path=self.repo_path)
        self.addCleanup(pipeline.delete)
        block = Block.create(
            f'{name}_block', 'data_loader', self.repo_path, language='python')
        Path(block.file_path).write_text(textwrap.dedent(code))
        pipeline.add_block(block)
        block.retry_config = configuration.get('retry_config')
        PipelineExecutor(pipeline).execute(global_vars={}, update_status=False)
        return pipeline.get_block(block.uuid)

    def test_a_block_that_imports_its_decorator_runs(self):
        block = self.run_block('''
            from mage_ai.data_preparation.decorators import data_loader

            @data_loader
            def load(**kwargs):
                return 41 + 1
        ''')
        self.assertEqual(list(block.output_variables()), ['output_0'])

    def test_an_imported_test_runs_and_fails_the_block(self):
        with self.assertRaisesRegex(Exception, 'Failed to pass tests'):
            self.run_block('''
                from mage_ai.data_preparation.decorators import test

                @data_loader
                def load(**kwargs):
                    return 1

                @test
                def right(output, **kwargs):
                    assert output == 2, 'the rows are wrong'
            ''')

    def test_a_block_without_decorated_functions_is_not_tried_again(self):
        with self.assertRaisesRegex(Exception, 'does not have any decorated functions') as caught:
            self.run_block('def load(**kwargs):\n    return 1\n')
        self.assertIs(caught.exception.retryable, False)
