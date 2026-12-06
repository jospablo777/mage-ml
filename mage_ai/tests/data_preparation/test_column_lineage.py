"""
Column lineage: a SQL block's columns from its query, a Python block's verified on the
run's stored outputs, and a dataset's detail with both.
"""
import textwrap
from pathlib import Path

from mage_ai.data_preparation import column_lineage, datasets
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration.fusion_verify import run_in_process
from mage_ai.orchestration.triggers.api import trigger_pipeline
from mage_ai.tests.base_test import DBTestCase

PROFILE = 'lineage_duckdb'
LOAD = '''
import pandas as pd


@data_loader
def load(*args, **kwargs):
    return pd.DataFrame({'id': [1, 2, 3], 'value': [10, 20, 30], 'note': ['a', 'b', 'c']})
'''
TRANSFORM = '''
@transformer
def transform(frame, *args, **kwargs):
    frame['value'] = frame['value'] + 1
    frame['flag'] = frame['id'] > 1
    return frame
'''


class ColumnLineageTest(DBTestCase):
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
        uuid = self.pipeline.uuid
        load = Block.create(f'{uuid}_load', 'data_loader', self.repo_path, pipeline=self.pipeline)
        Path(load.file_path).write_text(textwrap.dedent(LOAD))
        transform = Block.create(f'{uuid}_transform', 'transformer', self.repo_path,
                                 pipeline=self.pipeline, upstream_block_uuids=[load.uuid])
        Path(transform.file_path).write_text(textwrap.dedent(TRANSFORM))
        summary = Block.create(
            f'{uuid}_summary', 'transformer', self.repo_path, pipeline=self.pipeline,
            language='sql', upstream_block_uuids=[load.uuid],
            configuration=dict(data_provider='duckdb', data_provider_profile=PROFILE,
                               data_provider_schema='main', export_write_policy='replace'),
        )
        Path(summary.file_path).write_text(
            "SELECT id, value * 2 AS double, upper(note) AS shout, 'x' AS tag "
            'FROM {{ df_1 }}')
        self.load, self.transform, self.summary = load.uuid, transform.uuid, summary.uuid
        self.pipeline = Pipeline.get(uuid, repo_path=self.repo_path)

    def run_pipeline(self):
        run = run_in_process(trigger_pipeline(self.pipeline.uuid, variables={}),
                             log=lambda _line: None)
        self.assertEqual(run.status, 'completed')
        return run.execution_partition

    def test_a_python_blocks_columns_are_verified_on_the_stored_outputs(self):
        partition = self.run_pipeline()
        found = {c['column']: c for c in column_lineage.columns(
            self.pipeline, self.transform, 'output_0', partition)}
        source = f'{self.pipeline.uuid}.{self.load}'
        self.assertEqual((found['id']['kind'], found['id']['sources']),
                         ('passed', [dict(dataset=source, column='id')]))
        self.assertEqual(found['value']['kind'], 'changed')
        self.assertEqual(found['flag'], dict(column='flag', basis='data', kind='new',
                                             sources=[]))

    def test_a_sql_blocks_columns_come_from_its_query(self):
        partition = self.run_pipeline()
        found = {c['column']: c for c in column_lineage.columns(
            self.pipeline, self.summary, 'output_0', partition)}
        source = f'{self.pipeline.uuid}.{self.load}'
        self.assertEqual(found['id'], dict(column='id', basis='query', kind='passed',
                                           sources=[dict(dataset=source, column='id')]))
        self.assertEqual((found['double']['kind'], found['double']['sources']),
                         ('derived', [dict(dataset=source, column='value')]))
        self.assertEqual(found['shout']['sources'], [dict(dataset=source, column='note')])
        self.assertEqual(found['tag']['kind'], 'computed')

    def test_a_datasets_detail_has_its_column_lineage(self):
        self.run_pipeline()
        entry = dict(id='summary', pipeline=self.pipeline.uuid, block=self.summary,
                     output='output_0')
        found = datasets.column_lineage(self.repo_path, entry)
        self.assertEqual([c['column'] for c in found], ['id', 'double', 'shout', 'tag'])
        self.assertIsNone(datasets.column_lineage(
            self.repo_path, dict(entry, block='missing')))


class QueryTemplatesTest(DBTestCase):
    def test_a_variable_in_quotes_does_not_stop_the_query_from_parsing(self):
        # '{{ variables("day") }}' became ''__mageml_value'' and the lineage was empty for
        # any query with a quoted variable (I-935).
        from types import SimpleNamespace

        block = SimpleNamespace(
            configuration=dict(data_provider='postgres'),
            content=("SELECT email AS contact, id FROM {{ df_1 }} "
                     "WHERE day = '{{ variables(\"day\") }}' {% if true %}{% endif %}"),
        )
        found = {c['column']: c for c in column_lineage._from_query(
            SimpleNamespace(uuid='p'), block, ['contact', 'id'], [('load', None)])}
        self.assertEqual(found['contact']['sources'], [dict(dataset='p.load', column='email')])
        self.assertEqual(found['contact']['kind'], 'passed')
        self.assertEqual(found['id']['sources'], [dict(dataset='p.load', column='id')])
