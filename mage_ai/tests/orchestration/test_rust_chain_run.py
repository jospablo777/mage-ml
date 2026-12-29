"""
A `mage run` of Rust blocks with cargo: a chain whose tests take the plan stays one query
(F-08), its table reaches storage without passing through Python (F-24), and a Python block
after it gets a DataFrame.
"""
import asyncio
import contextlib
import glob
import io
import os
import shutil
import tempfile
import textwrap
import unittest
from pathlib import Path
from unittest.mock import patch

import polars as pl

from mage_ai.data_preparation.models.block import Block, rust
from mage_ai.data_preparation.models.block.rust import source as block_source
from mage_ai.data_preparation.models.constants import BlockType
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration.fusion import execute_in_stages
from mage_ai.tests.base_test import DBTestCase

LOAD = '''
use mage::prelude::*;

fn load_data() -> Result<LazyFrame> {
    for done in 1..=20u64 {
        mage::progress("Reading", done, 20);
    }
    Ok(df!("a" => [1i64, 2, 3], "s" => ["x", "y", "z"])?.lazy())
}

fn test_positive(output: &LazyFrame) -> Result<()> {
    let negative = output.clone().filter(col("a").lt(lit(0))).collect()?.height();
    ensure!(negative == 0, "negative values");
    Ok(())
}
'''
DOUBLE = '''
use mage::prelude::*;

fn transform(input: LazyFrame) -> Result<LazyFrame> {
    Ok(input.with_column(col("a") * lit(2)))
}

fn test_rows(output: &DataFrame) -> Result<()> {
    ensure!(output.height() == 3, "rows");
    Ok(())
}
'''
CHECK = '''
@transformer
def check(frame, **kwargs):
    print('received', type(frame).__name__)
    return frame


@test
def test_type(frame):
    assert type(frame).__name__ == 'DataFrame'
'''


class PlanTestsTest(unittest.TestCase):
    def table_tests(self, *signatures):
        code = LOAD.split('fn test_positive')[0] + '\n'.join(
            f'fn test_{i}{signature} {{ Ok(()) }}' for i, signature in enumerate(signatures))
        return block_source.analyze(code, BlockType.DATA_LOADER).table_tests

    def test_only_a_test_that_takes_the_plan_leaves_the_block_in_its_chain(self):
        result = ' -> Result<()>'
        self.assertEqual(self.table_tests(
            f'(output: &LazyFrame){result}', f'(\n    output: &LazyFrame,\n){result}',
            f'(o: &polars::prelude::LazyFrame){result}', f'(output: &DataFrame){result}',
            f'(output: &Value){result}', f'(output: /* &LazyFrame */ &DataFrame){result}',
        ), ['test_3', 'test_4', 'test_5'])


@unittest.skipIf(shutil.which('cargo') is None, 'Rust is not installed')
class RustChainRunTest(DBTestCase):
    def pipeline(self, *blocks):
        pipeline = Pipeline.create(self._testMethodName, repo_path=self.repo_path)
        self.addCleanup(pipeline.delete)
        upstream = []
        for name, kind, language, code in blocks:
            block = Block.create(f'{self._testMethodName}_{name}', kind, self.repo_path,
                                 language=language)
            Path(block.file_path).write_text(textwrap.dedent(code))
            pipeline.add_block(block, upstream_block_uuids=[b.uuid for b in upstream])
            upstream = [block]
        return Pipeline.get(pipeline.uuid, repo_path=self.repo_path)

    def test_the_table_of_a_chain_goes_to_storage_as_its_file(self):
        pipeline = self.pipeline(
            ('load', 'data_loader', 'rust', LOAD), ('double', 'transformer', 'rust', DOUBLE),
            ('check', 'transformer', 'python', CHECK))
        name = self._testMethodName
        read, made = [], []
        # Its own folder: in the shared one, another test's chain may be running.
        temporary = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, temporary, True)
        chain = rust.execute_rust_chain

        def recorded(*args, **kwargs):
            run = chain(*args, **kwargs)
            made.extend(glob.glob(os.path.join(temporary, 'mage_rust_*')))
            read.extend(type(output) for output in run.outputs)
            return run

        output = io.StringIO()
        with patch.object(rust, 'execute_rust_chain', recorded), \
                patch.object(tempfile, 'tempdir', temporary), \
                contextlib.redirect_stdout(output):
            asyncio.run(execute_in_stages(pipeline, {}, run_tests=True))
        text = output.getvalue()
        # One chain, whose table Python never held.
        self.assertEqual(read, [pl.LazyFrame], text)
        self.assertIn(f'{name}_load: 1/1 tests passed.', text)
        self.assertIn('Reading: 100 % (20 of 20)', text)
        self.assertNotIn('\x1e', text)
        self.assertIn('received DataFrame', text)
        stored = pipeline.variable_manager.get_variable(
            pipeline.uuid, f'{name}_double', 'output_0')
        self.assertIsInstance(stored, pl.DataFrame)
        self.assertEqual(stored['a'].to_list(), [2, 4, 6])
        self.assertEqual(len(made), 1)
        self.assertEqual(glob.glob(os.path.join(temporary, 'mage_rust_*')), [])
