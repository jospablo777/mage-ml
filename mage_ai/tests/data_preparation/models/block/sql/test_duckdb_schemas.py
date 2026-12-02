"""
DuckDB SQL blocks in a schema of their own (I-643): a block writes its table in its
data_provider_schema, the block after it reads it there, and a Python block's DataFrame is
uploaded into the reading block's schema. `{{ df_1 }}` named the table without its schema,
so the reads went to main.
"""
import textwrap
from pathlib import Path

import duckdb

from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.tests.base_test import DBTestCase

PROFILE = 'schemas_duckdb'


class DuckDBSchemaTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        self.database = Path(self.repo_path) / f'{self.pipeline.uuid}.duckdb'
        io_config = Path(self.repo_path) / 'io_config.yaml'
        previous = io_config.read_text() if io_config.exists() else None
        io_config.write_text(f'{PROFILE}:\n  DUCKDB_DATABASE: {self.database}\n')
        self.addCleanup(
            lambda: io_config.write_text(previous) if previous is not None
            else io_config.unlink(),
        )

    def block(self, name, code, upstream=(), language='sql'):
        configuration = dict(
            data_provider='duckdb', data_provider_profile=PROFILE,
            data_provider_schema='analytics', export_write_policy='replace',
        ) if language == 'sql' else None
        block = Block.create(
            f'{self.pipeline.uuid}_{name}', 'transformer' if upstream else 'data_loader',
            self.repo_path, pipeline=self.pipeline, language=language,
            upstream_block_uuids=[b.uuid for b in upstream], configuration=configuration,
        )
        Path(block.file_path).write_text(textwrap.dedent(code))
        return block

    def test_sql_blocks_in_a_schema_read_each_other_and_python_outputs_there(self):
        load = self.block('load', '''
            import pandas as pd


            @data_loader
            def load(*args, **kwargs):
                return pd.DataFrame({'n': [1, 2, 3]})
        ''', language='python')
        double = self.block('double', 'SELECT n * 2 AS d FROM {{ df_1 }}', [load])
        total = self.block('total', 'SELECT sum(d) AS total FROM {{ df_1 }}', [double])
        pipeline = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)
        for uuid in (load.uuid, double.uuid, total.uuid):
            pipeline.get_block(uuid).execute_sync(run_all_blocks=True, update_status=False)

        with duckdb.connect(str(self.database), read_only=True) as connection:
            found = connection.execute(
                'SELECT total FROM analytics.'
                f'{pipeline.get_block(total.uuid).table_name}'
            ).fetchone()[0]
            schemas = {r[0] for r in connection.execute(
                'SELECT DISTINCT table_schema FROM information_schema.tables',
            ).fetchall()}
        self.assertEqual(found, 12)
        # Everything went to the blocks' schema, the uploaded DataFrame too.
        self.assertEqual(schemas, {'analytics'})
