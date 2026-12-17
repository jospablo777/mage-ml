"""
`mage outputs list` and `show`: what a run's blocks stored, read without opening the data
folder (the agent skills' analyze step had no command for it).
"""
import json
import textwrap
from pathlib import Path

from typer.testing import CliRunner

from mage_ai.cli.main import app
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.tests.base_test import DBTestCase

LOAD = '''
import pandas as pd


@data_loader
def load(*args, **kwargs):
    return pd.DataFrame({'id': [1, 2, 3], 'visits': pd.array([3, None, 7], dtype='Int64')})
'''

SUMMARY = '''
@transformer
def summary(frame, *args, **kwargs):
    return {'rows': len(frame)}
'''

runner = CliRunner()


class OutputsCommandTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        uuid = self.pipeline.uuid
        load = Block.create(f'{uuid}_load', 'data_loader', self.repo_path, pipeline=self.pipeline)
        Path(load.file_path).write_text(textwrap.dedent(LOAD))
        summary = Block.create(f'{uuid}_summary', 'transformer', self.repo_path,
                               pipeline=self.pipeline, upstream_block_uuids=[load.uuid])
        Path(summary.file_path).write_text(textwrap.dedent(SUMMARY))
        self.load_uuid, self.summary_uuid = load.uuid, summary.uuid
        self.pipeline = Pipeline.get(uuid, repo_path=self.repo_path)
        from mage_ai.data_preparation.executors.executor_factory import (
            ExecutorFactory,
        )

        ExecutorFactory.get_pipeline_executor(self.pipeline).execute(
            analyze_outputs=False, global_vars={}, record_run=True, update_status=False,
        )

    def invoke(self, *args):
        result = runner.invoke(app, ['outputs', *args])
        self.assertIn(result.exit_code, (0, 1), result.output)
        return result

    def test_list_names_each_blocks_outputs_with_rows_and_columns(self):
        result = self.invoke('list', self.repo_path, self.pipeline.uuid, '--json')
        self.assertEqual(result.exit_code, 0, result.output)
        listed = {o['block']: o for o in json.loads(result.output)['outputs']}
        load = listed[self.load_uuid]
        self.assertEqual(load['rows'], 3, f'expected 3 rows, got {load}')
        self.assertEqual([c['name'] for c in load['columns']], ['id', 'visits'])

    def test_show_prints_the_columns_and_the_first_rows(self):
        result = self.invoke('show', self.repo_path, self.pipeline.uuid, self.load_uuid,
                             '--rows', '2', '--json')
        self.assertEqual(result.exit_code, 0, result.output)
        shown = json.loads(result.output)
        self.assertEqual(shown['head'], [{'id': 1, 'visits': 3}, {'id': 2, 'visits': None}],
                         f'expected the first 2 rows with the missing visit kept: {shown}')

    def test_show_prints_a_value_that_is_not_a_table(self):
        result = self.invoke('show', self.repo_path, self.pipeline.uuid, self.summary_uuid,
                             '--json')
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertEqual(json.loads(result.output)['value'], {'rows': 3})

    def test_a_block_with_nothing_stored_says_so(self):
        result = self.invoke('show', self.repo_path, self.pipeline.uuid, self.load_uuid,
                             '--output', '5')
        self.assertEqual(result.exit_code, 1)
        self.assertIn('has no stored output_5', result.output)


class GeometryTextTest(DBTestCase):
    def test_geometry_columns_print_as_wkt(self):
        # A GeoDataFrame output printed its geometry as the WKB bytes stored in the file.
        import geopandas as gpd
        import pyarrow.parquet as pq

        from mage_ai.cli.outputs import _geometry_as_text

        path = Path(self.repo_path, 'geo_output.parquet')
        self.addCleanup(path.unlink, missing_ok=True)
        gpd.GeoDataFrame({'name': ['a']}, geometry=gpd.points_from_xy([-84.5], [9.5]),
                         crs='EPSG:4326').to_parquet(path)
        table = pq.read_table(path)
        frame = _geometry_as_text(table.to_pandas(), table.schema.metadata)
        self.assertEqual(frame['geometry'].tolist(), ['POINT (-84.5 9.5)'])
        self.assertEqual(frame['name'].tolist(), ['a'])
