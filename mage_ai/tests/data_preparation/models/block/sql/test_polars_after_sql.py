"""A Python block after a SQL block gets its rows in the type its parameter asks for (F-35)."""
from pathlib import Path

from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.tests.base_test import DBTestCase

PROFILE = 'polars_after_sql_duckdb'


class PolarsAfterSqlTest(DBTestCase):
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

    def test_the_next_blocks_hint_decides(self):
        load = Block.create(
            f'{self.pipeline.uuid}_load', 'data_loader', self.repo_path, pipeline=self.pipeline,
            language='sql',
            configuration=dict(data_provider='duckdb', data_provider_profile=PROFILE,
                               data_provider_schema='main'),
        )
        Path(load.file_path).write_text("SELECT 1 AS id, 'a' AS name")
        blocks = {}
        for name, hint in (('polars', 'pl.DataFrame'), ('pandas', 'pd.DataFrame')):
            block = blocks[name] = Block.create(
                f'{self.pipeline.uuid}_{name}', 'transformer', self.repo_path,
                pipeline=self.pipeline, upstream_block_uuids=[load.uuid],
            )
            Path(block.file_path).write_text(
                'import pandas as pd\nimport polars as pl\n\n\n@transformer\n'
                f'def transform(rows: {hint}, *args, **kwargs):\n'
                "    return {'type': type(rows).__module__.split('.')[0], "
                "'columns': list(rows.columns)}\n")
        pipeline = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)
        pipeline.get_block(load.uuid).execute_sync()
        for name, block in blocks.items():
            with self.subTest(hint=name):
                [found] = pipeline.get_block(block.uuid).execute_sync()['output']
                self.assertEqual(found, {'type': name, 'columns': ['id', 'name']})
