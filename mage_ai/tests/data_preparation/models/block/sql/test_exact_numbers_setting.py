"""
L-245: a SQL block's exact_numbers read with bool(), so exact_numbers: "false" (quoted in
the pipeline's YAML) loaded exact decimals as if it were true. Quoted true/false read as
their boolean, and a value that is neither names the block and the setting.
"""
from decimal import Decimal
from pathlib import Path

from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.tests.base_test import DBTestCase

PROFILE = 'exact_numbers_duckdb'


class ExactNumbersSettingTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        database = Path(self.repo_path) / f'{self.pipeline.uuid}.duckdb'
        io_config = Path(self.repo_path) / 'io_config.yaml'
        previous = io_config.read_text() if io_config.exists() else None
        io_config.write_text(f'{PROFILE}:\n  DUCKDB_DATABASE: {database}\n')
        self.addCleanup(
            lambda: io_config.write_text(previous) if previous is not None
            else io_config.unlink(),
        )

    def amount(self, exact_numbers):
        """The first value of a DECIMAL(10, 2) column the block loads."""
        block = Block.create(
            self.faker.unique.word(), 'data_loader', self.repo_path, pipeline=self.pipeline,
            language='sql',
            configuration=dict(
                data_provider='duckdb', data_provider_profile=PROFILE,
                data_provider_schema='main', exact_numbers=exact_numbers,
            ),
        )
        Path(block.file_path).write_text('SELECT CAST(1.25 AS DECIMAL(10, 2)) AS amount')
        pipeline = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)
        output = pipeline.get_block(block.uuid).execute_sync(from_notebook=True)['output'][0]
        return output['amount'].iloc[0]

    def test_quoted_false_loads_floats_and_quoted_true_exact_decimals(self):
        for value in ('false', 'no', False):
            with self.subTest(value=value):
                found = self.amount(value)
                self.assertNotIsInstance(found, Decimal)
                self.assertEqual(float(found), 1.25)
        for value in ('true', True):
            with self.subTest(value=value):
                self.assertEqual(self.amount(value), Decimal('1.25'))

    def test_a_value_that_is_neither_names_the_setting(self):
        with self.assertRaisesRegex(Exception, 'exact_numbers setting must be true or false'):
            self.amount('maybe')
