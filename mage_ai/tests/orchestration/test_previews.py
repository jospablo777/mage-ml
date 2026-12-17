"""
Change previews (ADR-0044): the blocks whose code changed since a completed run, and those
after them, run again on that run's stored inputs in a partition of their own, and their
outputs are compared with the run's. Exporters never run.
"""
import textwrap
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration import previews
from mage_ai.orchestration.fusion_verify import run_in_process
from mage_ai.orchestration.triggers.api import trigger_pipeline
from mage_ai.tests.base_test import DBTestCase

LOAD = '''
import pandas as pd


@data_loader
def load(*args, **kwargs):
    return pd.DataFrame({'id': range(5), 'value': [i * 10 for i in range(5)]})
'''

TRANSFORM = '''
@transformer
def transform(frame, *args, **kwargs):
    frame['double'] = frame['value'] * {multiplier}
    return frame[frame['id'] < {rows}]
'''

EXPORT = '''
@data_exporter
def export(frame, *args, **kwargs):
    raise Exception('a preview ran an exporter')
'''


class ChangePreviewTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        uuid = self.pipeline.uuid
        load = Block.create(f'{uuid}_load', 'data_loader', self.repo_path, pipeline=self.pipeline)
        Path(load.file_path).write_text(textwrap.dedent(LOAD))
        transform = Block.create(
            f'{uuid}_transform', 'transformer', self.repo_path, pipeline=self.pipeline,
            upstream_block_uuids=[load.uuid],
        )
        self.transform_path = Path(transform.file_path)
        self.set_transform(multiplier=2, rows=5)
        export = Block.create(
            f'{uuid}_export', 'data_exporter', self.repo_path, pipeline=self.pipeline,
            upstream_block_uuids=[transform.uuid],
        )
        Path(export.file_path).write_text(textwrap.dedent(EXPORT.replace('raise', 'return')))
        self.export_path = Path(export.file_path)
        self.load_uuid, self.transform_uuid, self.export_uuid = load.uuid, transform.uuid, \
            export.uuid
        self.pipeline = Pipeline.get(uuid, repo_path=self.repo_path)

    def set_transform(self, multiplier, rows):
        self.transform_path.write_text(
            textwrap.dedent(TRANSFORM.format(multiplier=multiplier, rows=rows)),
        )

    def baseline(self):
        run = trigger_pipeline(self.pipeline.uuid, variables={})
        run = run_in_process(run, log=lambda _line: None)
        self.assertEqual(run.status, 'completed')
        return run

    def preview(self, **kwargs):
        created = previews.create(self.pipeline, **kwargs)
        return previews.run(
            Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path), created['id'],
            log=lambda _line: None,
        )

    def test_a_baseline_run_with_mage_run_is_previewed(self):
        # `mage run` stores its outputs in no partition: the preview took None for the
        # baseline's folder and failed (Linux campaign, L-139).
        from typer.testing import CliRunner

        from mage_ai.cli.main import app
        from mage_ai.orchestration.db.models.schedules import PipelineRun

        result = CliRunner().invoke(app, ['run', self.repo_path, self.pipeline.uuid])
        self.assertEqual(result.exit_code, 0, result.output)
        baseline = PipelineRun.query.filter(
            PipelineRun.pipeline_uuid == self.pipeline.uuid,
        ).order_by(PipelineRun.id.desc()).first()
        self.assertIsNone(baseline.execution_partition)
        self.set_transform(multiplier=3, rows=5)
        preview = self.preview()
        self.assertEqual(preview['state'], 'done', preview.get('error'))
        blocks = {b['block_uuid']: b for b in preview['blocks']}
        self.assertEqual(blocks[self.load_uuid]['status'], 'unchanged')
        transform = blocks[self.transform_uuid]
        self.assertEqual(transform['status'], 'previewed', transform.get('error'))
        # Compared with the outputs `mage run` stored: the doubles became triples.
        self.assertEqual(transform['outputs']['output_0']['result'], 'differs')
        self.assertEqual(transform['outputs']['output_0']['diff']['columns'], {'double': 4})
        # Those outputs are untouched.
        stored = self.pipeline.variable_manager.get_variable(
            self.pipeline.uuid, self.transform_uuid, 'output_0', partition=None,
        )
        self.assertEqual(list(stored['double']), [0, 20, 40, 60, 80])

    def test_a_changed_transformer_reruns_on_the_baseline_inputs_and_its_rows_compare(self):
        baseline = self.baseline()
        # Doubles become triples, and the last row is dropped; the exporter now raises.
        self.set_transform(multiplier=3, rows=4)
        self.export_path.write_text(textwrap.dedent(EXPORT))

        preview = self.preview()

        self.assertEqual(preview['state'], 'done', preview.get('error'))
        self.assertEqual(preview['baseline_run_id'], baseline.id)
        rows = {r['block_uuid']: r for r in preview['blocks']}
        self.assertEqual(rows[self.load_uuid]['status'], 'unchanged')
        self.assertEqual(rows[self.export_uuid]['status'], 'not run')
        self.assertIn('never run exporters', rows[self.export_uuid]['reason'])
        transform = rows[self.transform_uuid]
        self.assertEqual(transform['status'], 'previewed', transform.get('error'))
        self.assertIn('its code changed', transform['reason'])
        diff = transform['outputs']['output_0']['diff']
        self.assertEqual(transform['outputs']['output_0']['result'], 'differs')
        # Keyed by id: row 4 removed; rows 1 to 3 have a new double; row 0 is 0 either way.
        self.assertEqual(diff['keys'], ['id'])
        self.assertEqual(
            (diff['added'], diff['removed'], diff['changed'], diff['unchanged']), (0, 1, 3, 1),
        )
        self.assertEqual(diff['columns'], {'double': 3})
        self.assertEqual(diff['samples']['removed'], [{'id': 4}])
        # The baseline's outputs are untouched.
        stored = self.pipeline.variable_manager.get_variable(
            self.pipeline.uuid, self.transform_uuid, 'output_0',
            partition=baseline.execution_partition,
        )
        self.assertEqual(list(stored['double']), [0, 20, 40, 60, 80])
        self.assertEqual(previews.listed(self.pipeline)[0]['state'], 'done')

        # Both outputs open in ColumnAtlas: the run's by its block run, the preview's by id.
        from mage_ai.column_atlas.sources import parse_source, resolve

        base_source = parse_source(dict(
            pipeline_uuid=self.pipeline.uuid, block_uuid=self.transform_uuid,
            block_run_id=transform['baseline_block_run_id'],
        ))
        preview_source = parse_source(dict(
            pipeline_uuid=self.pipeline.uuid, block_uuid=self.transform_uuid,
            preview_id=preview['id'],
        ))
        self.assertNotEqual(base_source.key, preview_source.key)
        self.assertNotEqual(resolve(base_source, self.repo_path).path,
                            resolve(preview_source, self.repo_path).path)
        self.assertIn(previews.partition(preview['id']),
                      resolve(preview_source, self.repo_path).path)

    def test_a_run_of_mage_run_is_a_baseline(self):
        # mage run keeps its outputs without a partition; a preview against such a run
        # failed joining None into the baseline's folder.
        from mage_ai.data_preparation.executors.executor_factory import (
            ExecutorFactory,
        )
        from mage_ai.orchestration.db.models.schedules import PipelineRun

        ExecutorFactory.get_pipeline_executor(self.pipeline).execute(
            analyze_outputs=False, global_vars={}, record_run=True, update_status=False,
        )
        baseline = PipelineRun.query.filter(
            PipelineRun.pipeline_uuid == self.pipeline.uuid,
        ).order_by(PipelineRun.id.desc()).first()
        self.assertIsNone(baseline.execution_partition,
                          'a recorded mage run should have no partition')
        self.set_transform(multiplier=3, rows=4)

        preview = self.preview()

        self.assertEqual(preview['state'], 'done', preview.get('error'))
        self.assertEqual(preview['baseline_run_id'], baseline.id)
        transform = {r['block_uuid']: r for r in preview['blocks']}[self.transform_uuid]
        self.assertEqual(transform['outputs']['output_0']['result'], 'differs',
                         f'the changed transformer should differ from the run: {transform}')

    def test_the_same_code_previews_nothing_and_a_failing_block_says_why(self):
        self.baseline()
        preview = self.preview()
        self.assertEqual(
            {r['status'] for r in preview['blocks']}, {'unchanged'},
        )
        self.transform_path.write_text(textwrap.dedent('''
            @transformer
            def transform(frame, *args, **kwargs):
                return frame['missing']
        '''))
        preview = self.preview()
        transform = {r['block_uuid']: r for r in preview['blocks']}[self.transform_uuid]
        self.assertEqual(transform['status'], 'failed')
        self.assertIn("KeyError: 'missing'", transform['error'])

    def test_what_reads_a_change_that_was_not_run_says_so(self):
        def block(uuid, *upstream, language='python'):
            return SimpleNamespace(uuid=uuid, type='transformer', language=language,
                                   configuration={}, upstream_blocks=list(upstream))

        query = block('query', language='sql')
        clean = block('clean', query)
        edited = block('edited', query)
        report = block('report', clean)
        with patch.object(previews, '_ordered', return_value=[query, clean, edited, report]):
            rows = {r['block_uuid']: r for r in previews.plan(
                None, dict(query='its code changed', edited='its code changed'),
            )}
        self.assertEqual(rows['query']['status'], 'not run')
        self.assertEqual((rows['clean']['status'], rows['clean']['reason']),
                         ('not run', 'it reads query, which changed and was not previewed'))
        self.assertEqual(rows['report']['reason'],
                         'it reads clean, which changed and was not previewed')
        # Its own change still runs, on the baseline's output of what it reads.
        self.assertEqual(rows['edited']['status'], 'run')
        self.assertIn("reads query's output from the baseline run", rows['edited']['reason'])

    def test_a_preview_source_must_name_a_preview_of_the_pipeline(self):
        from mage_ai.column_atlas.errors import AtlasError
        from mage_ai.column_atlas.sources import parse_source, resolve

        for bad in ('../x', 'a b', 7):
            with self.assertRaises(AtlasError):
                parse_source(dict(pipeline_uuid='p', block_uuid='b', preview_id=bad))
        with self.assertRaises(AtlasError):
            parse_source(dict(pipeline_uuid='p', block_uuid='b', preview_id='a1',
                              block_run_id=3))
        with self.assertRaisesRegex(AtlasError, 'preview does not exist'):
            resolve(parse_source(dict(pipeline_uuid=self.pipeline.uuid,
                                      block_uuid=self.transform_uuid, preview_id='nope1')),
                    self.repo_path)

    def test_a_pipeline_without_a_completed_run_cannot_be_previewed(self):
        with self.assertRaisesRegex(previews.PreviewError, 'no completed run'):
            previews.create(self.pipeline)

    def test_the_command_prints_each_block_and_its_rows(self):
        from typer.testing import CliRunner

        from mage_ai.cli.main import app

        self.baseline()
        self.set_transform(multiplier=3, rows=4)
        with patch('mage_ai.cli.quality._run_records_setup', return_value=self.pipeline):
            result = CliRunner().invoke(
                app, ['preview', self.repo_path, self.pipeline.uuid,
                      '--key', f'{self.transform_uuid}=id'],
            )
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertIn(f'{self.transform_uuid}  previewed: its code changed', result.output)
        self.assertIn('0 added, 1 removed, 3 changed (double 3), 1 unchanged, by id',
                      result.output)
        self.assertIn('writes to a destination; previews never run exporters', result.output)


SQL_PROFILE = 'previews_duckdb'


class SqlPreviewTest(DBTestCase):
    """SQL blocks run in the warehouse into the preview schema, never into their tables."""

    def setUp(self):
        super().setUp()
        self.pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        self.database = Path(self.repo_path) / f'{self.pipeline.uuid}.duckdb'
        io_config = Path(self.repo_path) / 'io_config.yaml'
        previous = io_config.read_text() if io_config.exists() else None
        io_config.write_text(f'{SQL_PROFILE}:\n  DUCKDB_DATABASE: {self.database}\n')
        self.addCleanup(
            lambda: io_config.write_text(previous) if previous is not None
            else io_config.unlink(),
        )
        uuid = self.pipeline.uuid
        load = Block.create(f'{uuid}_load', 'data_loader', self.repo_path, pipeline=self.pipeline)
        Path(load.file_path).write_text(textwrap.dedent(LOAD))
        self.double = self.sql('double', 'SELECT id, value * 2 AS double FROM {{ df_1 }}', [load])
        self.total = self.sql('total', 'SELECT sum(double) AS total FROM {{ df_1 }}',
                              [self.double])
        after = Block.create(f'{uuid}_after', 'transformer', self.repo_path,
                             pipeline=self.pipeline, upstream_block_uuids=[self.total.uuid])
        Path(after.file_path).write_text(textwrap.dedent('''
            @transformer
            def after(frame, *args, **kwargs):
                frame['half'] = frame['total'] / 2
                return frame
        '''))
        self.load_uuid, self.after_uuid = load.uuid, after.uuid
        self.pipeline = Pipeline.get(uuid, repo_path=self.repo_path)

    def sql(self, name, query, upstream):
        block = Block.create(
            f'{self.pipeline.uuid}_{name}', 'transformer', self.repo_path,
            pipeline=self.pipeline, language='sql',
            upstream_block_uuids=[b.uuid for b in upstream],
            configuration=dict(data_provider='duckdb', data_provider_profile=SQL_PROFILE,
                               data_provider_schema='main', export_write_policy='replace'),
        )
        Path(block.file_path).write_text(query)
        return block

    def query(self, statement):
        import duckdb

        with duckdb.connect(str(self.database), read_only=True) as connection:
            return connection.execute(statement).fetchall()

    def baseline(self):
        run = trigger_pipeline(self.pipeline.uuid, variables={})
        run = run_in_process(run, log=lambda _line: None)
        self.assertEqual(run.status, 'completed')
        return run

    def preview(self):
        created = previews.create(self.pipeline)
        return previews.run(
            Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path), created['id'],
            log=lambda _line: None,
        )

    def test_a_changed_sql_block_writes_the_preview_schema_and_the_blocks_after_read_it(self):
        self.baseline()
        double_table = self.pipeline.get_block(self.double.uuid).table_name
        total_table = self.pipeline.get_block(self.total.uuid).table_name
        Path(self.double.file_path).write_text(
            'SELECT id, value * 3 AS double FROM {{ df_1 }} WHERE id < 4')

        preview = self.preview()

        self.assertEqual(preview['state'], 'done', preview.get('error'))
        rows = {r['block_uuid']: r for r in preview['blocks']}
        for uuid in (self.double.uuid, self.total.uuid, self.after_uuid):
            self.assertEqual(rows[uuid]['status'], 'previewed', rows[uuid].get('error'))
        pid = preview['id']
        self.assertEqual(rows[self.double.uuid]['table'], f'mage_preview.{double_table}_{pid}')
        # The block after it read the preview's table: 0 + 30 + 60 + 90.
        self.assertEqual(self.query(f'SELECT total FROM mage_preview.{total_table}_{pid}'),
                         [(180,)])
        # Compared with the block's own relation in the warehouse: the baseline ran it as a
        # view of a compiled chain, which kept no rows of it.
        compared = rows[self.double.uuid]['outputs']['table']
        self.assertIn(f'against main.{double_table} as it is now', compared['detail'])
        diff = compared['diff']
        self.assertEqual((diff['removed'], diff['changed'], diff['unchanged']), (1, 3, 1))
        self.assertEqual(rows[self.after_uuid]['outputs']['output_0']['result'], 'differs')
        # The blocks' own tables keep the run's rows: 0 + 20 + 40 + 60 + 80.
        self.assertEqual(self.query(f'SELECT total FROM main.{total_table}'), [(200,)])
        self.assertEqual(self.pipeline.get_block(self.double.uuid).configuration[
            'data_provider_schema'], 'main')
        # The load block's DataFrame was uploaded for the SQL block into the preview schema.
        recorded = {t['block_uuid'] for t in preview['tables']}
        self.assertEqual(recorded, {self.load_uuid, self.double.uuid, self.total.uuid})

        # Removing the preview drops its tables.
        with patch.object(previews, 'KEEP', 0):
            previews._prune(self.pipeline)
        self.assertEqual(self.query(
            "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'mage_preview'"
        ), [(0,)])
        self.assertEqual(previews.listed(self.pipeline), [])

    def test_sql_previews_can_be_off_and_a_schema_that_cannot_be_made_says_how(self):
        self.baseline()
        Path(self.double.file_path).write_text('SELECT id, value AS double FROM {{ df_1 }}')
        config = SimpleNamespace(previews=dict(sql=False))
        with patch('mage_ai.data_preparation.repo_manager.get_repo_config',
                   return_value=config):
            preview = self.preview()
        double = {r['block_uuid']: r for r in preview['blocks']}[self.double.uuid]
        self.assertEqual(double['status'], 'not run')
        self.assertIn('previews of SQL blocks are off', double['reason'])

        def refused(loader, provider, statement):
            raise RuntimeError('permission denied for database lake')

        with patch('mage_ai.orchestration.preview_tables._run', side_effect=refused):
            preview = self.preview()
        double = {r['block_uuid']: r for r in preview['blocks']}[self.double.uuid]
        self.assertEqual(double['status'], 'failed')
        self.assertIn('cannot create the preview schema mage_preview with the profile '
                      f'{SQL_PROFILE} (permission denied for database lake)', double['error'])
        self.assertIn('set previews.schema in metadata.yaml', double['error'])
