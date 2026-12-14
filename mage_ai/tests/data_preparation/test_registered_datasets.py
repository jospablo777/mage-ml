"""
Datasets (ADR-0046): block outputs a project names in datasets.yaml, their status read from
recorded runs and the stored output's footer, freshness kept apart from checks, and the
datasets each one reads or feeds.
"""
import textwrap
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import yaml

from mage_ai.data_preparation import datasets
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration.fusion_verify import run_in_process
from mage_ai.orchestration.triggers.api import trigger_pipeline
from mage_ai.tests.base_test import DBTestCase

LOAD = '''
import pandas as pd


@data_loader
def load(*args, **kwargs):
    return pd.DataFrame({
        'day': pd.to_datetime(['2026-11-20', '2026-11-21', '2026-11-22'], utc=True),
        'sales': [10, 20, 30],
    })
'''

TOTAL = '''
@transformer
def total(frame, *args, **kwargs):
    return frame.groupby('day', as_index=False)['sales'].sum()
'''


class DatasetsTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.addCleanup(lambda: Path(self.repo_path, datasets.FILE).unlink(missing_ok=True))
        self.pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        uuid = self.pipeline.uuid
        load = Block.create(f'{uuid}_load', 'data_loader', self.repo_path, pipeline=self.pipeline)
        Path(load.file_path).write_text(textwrap.dedent(LOAD))
        total = Block.create(f'{uuid}_total', 'transformer', self.repo_path,
                             pipeline=self.pipeline, upstream_block_uuids=[load.uuid])
        Path(total.file_path).write_text(textwrap.dedent(TOTAL))
        self.load_uuid, self.total_uuid = load.uuid, total.uuid
        self.pipeline = Pipeline.get(uuid, repo_path=self.repo_path)

    def run_once(self):
        run = run_in_process(trigger_pipeline(self.pipeline.uuid, variables={}),
                             log=lambda _line: None)
        self.assertEqual(run.status, 'completed')
        return run

    def register(self, **entry):
        return datasets.register(self.repo_path, dict(
            pipeline=self.pipeline.uuid, **entry,
        ))

    def test_coverage_lists_a_partitioned_datasets_gaps_by_state(self):
        import asyncio

        from mage_ai.orchestration.db.models.schedules import PipelineRun
        from mage_ai.orchestration.partition_runs import run_partition

        entry = self.register(id='daily_totals', block=self.total_uuid)
        self.assertIsNone(datasets.coverage(self.repo_path, entry))

        asyncio.run(self.pipeline.update(dict(partitions=dict(
            key='day', daily=dict(start='2026-11-01'),
        ))))
        pipeline = Pipeline.get(self.pipeline.uuid, repo_path=self.repo_path)
        status = PipelineRun.PipelineRunStatus
        for day, state in [('01', status.COMPLETED), ('02', status.COMPLETED),
                           ('03', status.FAILED)]:
            run_partition(pipeline, f'2026-11-{day}')[0].update(
                status=state, completed_at=datetime.now(timezone.utc),
            )

        found = datasets.coverage(self.repo_path, entry,
                                  now=datetime(2026, 11, 7, 12, tzinfo=timezone.utc))
        self.assertEqual((found['key'], found['kind'], found['total']), ('day', 'daily', 6))
        self.assertEqual((found['counts']['done'], found['counts']['failed'],
                          found['counts']['missing']), (2, 1, 3))
        # Consecutive partitions in one state are one gap.
        self.assertEqual(found['gaps'], [
            dict(state='failed', first='2026-11-03', last='2026-11-03', count=1),
            dict(state='missing', first='2026-11-04', last='2026-11-06', count=3),
        ])
        self.assertEqual(found['gaps_total'], 2)
        self.assertEqual([c['state'] for c in found['strip']],
                         ['done', 'done', 'failed', 'missing', 'missing', 'missing'])

    def test_a_registered_output_reports_its_rows_columns_and_data_through(self):
        raw = self.register(id='raw_sales', block=self.load_uuid, owner='ana@example.com')
        daily = self.register(
            id='daily_sales', name='Daily sales', block=self.total_uuid,
            time_column='day', max_age='1d', description='Sales per day.',
        )
        self.assertIn('id: daily_sales', Path(self.repo_path, datasets.FILE).read_text())
        before = datasets.status(self.repo_path, daily)
        self.assertEqual((before['published_at'], before['checks']['state']), (None, 'unknown'))
        self.assertEqual(before['freshness']['reason'], 'The output has no day values.')

        run = self.run_once()
        found = datasets.status(self.repo_path, daily)
        self.assertEqual(found['pipeline_run_id'], run.id)
        self.assertEqual(found['rows'], 3)
        self.assertEqual([c['name'] for c in found['columns']], ['day', 'sales'])
        self.assertTrue(found['data_through'].startswith('2026-11-22'))
        # The data ends 2026-11-22: stale against a day, however recently it was published.
        self.assertEqual(found['freshness']['state'], 'stale')
        self.assertEqual(found['freshness']['basis'], 'data')
        self.assertEqual(found['checks'], dict(state='passing', failing=[]))

        deps = datasets.dependencies(self.repo_path, datasets.load(self.repo_path), daily)
        self.assertEqual(deps['upstream'], [dict(id='raw_sales', via='block')])
        self.assertEqual(datasets.dependencies(
            self.repo_path, datasets.load(self.repo_path), raw,
        )['downstream'], [dict(id='daily_sales', via='block')])
        # By the owner's address: the pipeline's random name can hold 'ana' too.
        self.assertEqual([d['id'] for d in datasets.search(datasets.load(self.repo_path),
                                                            'ana@example sales')],
                         ['raw_sales'])

    def test_freshness_by_publication_and_its_unknown_states(self):
        now = datetime(2026, 11, 27, tzinfo=timezone.utc)
        published = now - timedelta(hours=2)
        entry = dict(max_age='6h')
        self.assertEqual(datasets.freshness(entry, published, None, now)['state'], 'fresh')
        self.assertEqual(datasets.freshness(dict(max_age='1h'), published, None, now)['state'],
                         'stale')
        self.assertEqual(datasets.freshness(dict(), published, None, now)['reason'],
                         'No max_age is set.')
        future = datasets.freshness(entry, now + timedelta(hours=1), None, now)
        self.assertEqual(future['reason'], 'Its time is in the future.')

    def test_bad_registrations_are_refused(self):
        for entry, message in [
            (dict(id='Bad Id', block=self.load_uuid), 'lowercase'),
            (dict(id='x', block='nope'), 'has no block nope'),
            (dict(id='x', block=self.load_uuid, max_age='soon'), 'max_age'),
            (dict(id='x', block=self.load_uuid, colour='red'), 'Unknown dataset fields'),
        ]:
            with self.assertRaisesRegex(datasets.DatasetError, message):
                self.register(**entry)
        self.register(id='first', block=self.load_uuid)
        with self.assertRaisesRegex(datasets.DatasetError, 'is the dataset first already'):
            self.register(id='second', block=self.load_uuid)
        datasets.unregister(self.repo_path, 'first')
        self.assertEqual(datasets.load(self.repo_path), [])

    def test_a_hand_edited_file_and_a_removed_pipeline_are_explained(self):
        path = Path(self.repo_path, datasets.FILE)
        path.write_text('datasets:\n  - id: orphan\n    block: b\n')
        with self.assertRaisesRegex(datasets.DatasetError, 'dataset orphan has no pipeline'):
            datasets.load(self.repo_path)
        path.write_text('datasets:\n  - pipeline: p\n    block: b\n')
        with self.assertRaisesRegex(datasets.DatasetError, 'dataset 1 has no id'):
            datasets.load(self.repo_path)
        path.write_text('datasets: [unclosed\n')
        with self.assertRaisesRegex(datasets.DatasetError, 'not valid YAML'):
            datasets.load(self.repo_path)
        path.unlink()

        kept = self.register(id='kept', block=self.load_uuid)
        document = yaml.safe_load(path.read_text())
        document['datasets'] += [
            dict(id='gone', pipeline='removed_pipeline', block='b'),
            dict(id='moved', pipeline=self.pipeline.uuid, block='renamed'),
        ]
        path.write_text(yaml.safe_dump(document))
        entries = {e['id']: e for e in datasets.load(self.repo_path)}
        gone = datasets.status(self.repo_path, entries['gone'])
        self.assertEqual(gone['checks']['failing'],
                         ['its pipeline removed_pipeline does not exist'])
        moved = datasets.status(self.repo_path, entries['moved'])
        self.assertEqual(moved['checks']['failing'],
                         [f'its block renamed is not in {self.pipeline.uuid}'])
        self.assertEqual(datasets.dependencies(self.repo_path, list(entries.values()), kept),
                         dict(upstream=[], downstream=[]))
        datasets.dependencies(self.repo_path, list(entries.values()), entries['gone'])

    def test_a_time_column_that_is_not_a_time_is_named(self):
        entry = self.register(id='by_sales', block=self.load_uuid, time_column='sales',
                              max_age='1d')
        self.run_once()
        found = datasets.status(self.repo_path, entry)
        self.assertEqual(found['freshness']['reason'], 'sales is not a date or a time.')

    def test_a_dataset_going_stale_and_fresh_again_notifies_once_each(self):
        from unittest.mock import patch

        from mage_ai.orchestration import pipeline_scheduler_original

        entry = self.register(id='daily_total', block=self.total_uuid, time_column='day',
                              max_age='3d', owner='ana@example.com')
        self.register(id='no_limit', block=self.load_uuid)
        self.run_once()
        sent = []

        def notify(repo_path, entry, change, found):
            sent.append((entry['id'], change, datasets.notification(entry, change, found)))

        # The data ends 2026-11-22: fresh on 11-24, stale on 11-27 (5 days), fresh at 11-24.
        def at(day):
            return datetime(2026, 11, day, tzinfo=timezone.utc)

        datasets.watch_freshness(self.repo_path, notify, now=at(24))
        self.assertEqual(sent, [])
        datasets.watch_freshness(self.repo_path, notify, now=at(27))
        datasets.watch_freshness(self.repo_path, notify, now=at(27))
        self.assertEqual([(i, c) for i, c, _ in sent], [('daily_total', 'stale')])
        message = sent[0][2]
        self.assertEqual(message['title'], 'Dataset stale: daily_total')
        self.assertEqual(message['summary'], 'daily_total (owner ana@example.com) is stale: '
                                             'its data is 5 days old, 3d allowed.')
        self.assertIn(f'Pipeline {self.pipeline.uuid}, block {self.total_uuid}',
                      message['details'])

        datasets.watch_freshness(self.repo_path, notify, now=at(24))
        self.assertEqual([(i, c) for i, c, _ in sent][-1], ('daily_total', 'fresh'))
        self.assertEqual(len(sent), 2)

        # A dataset no longer registered is forgotten.
        datasets.unregister(self.repo_path, entry['id'])
        datasets.watch_freshness(self.repo_path, notify)
        self.assertEqual(datasets._read_alerts(self.repo_path), {})

        # The scheduler checks at most every CHECK_EVERY_SECONDS.
        with patch.object(datasets, 'watch_freshness') as watch, \
                patch.object(pipeline_scheduler_original, '_datasets_checked_at', None):
            pipeline_scheduler_original.check_datasets()
            pipeline_scheduler_original.check_datasets()
        self.assertEqual(watch.call_count, 1)

    def test_ages_read_in_their_largest_unit(self):
        self.assertEqual(datasets.describe_age(3 * 86400 + 5), '3 days')
        self.assertEqual(datasets.describe_age(3600), '1 hour')
        self.assertEqual(datasets.describe_age(150), '2 minutes')
        self.assertEqual(datasets.describe_age(9), '9 seconds')

    def test_registering_keeps_the_files_comments_and_other_keys(self):
        # The file was rewritten whole: comments, tags and other keys were lost (I-912).
        self.register(id='first_sales', block=self.load_uuid, owner='ana@example.com')
        path = Path(self.repo_path, datasets.FILE)
        text = path.read_text()
        path.write_text(
            '# Datasets the sales team relies on.\n'
            'tags:\n  finance:\n    readers: admin  # the auditors\n'
            + text.replace('owner: ana@example.com',
                           'owner: ana@example.com  # until March'),
        )
        self.register(id='daily_totals', block=self.total_uuid)
        self.register(id='first_sales', block=self.load_uuid, owner='bo@example.com')
        saved = path.read_text()
        self.assertIn('# Datasets the sales team relies on.', saved)
        self.assertIn('readers: admin  # the auditors', saved)
        self.assertIn('owner: bo@example.com', saved)
        self.assertEqual([e['id'] for e in datasets.load(self.repo_path)],
                         ['first_sales', 'daily_totals'])
        datasets.unregister(self.repo_path, 'daily_totals')
        saved = path.read_text()
        self.assertNotIn('daily_totals', saved)
        self.assertIn('tags:', saved)
        self.assertEqual(yaml.safe_load(saved)['tags'], dict(finance=dict(readers='admin')))

    def test_registrations_at_once_keep_every_dataset(self):
        # Each read the file and wrote it back: the last write lost the others.
        import threading

        datasets.register(self.repo_path, dict(id='first_one', pipeline=self.pipeline.uuid,
                                               block=self.load_uuid))
        errors = []

        def register(number):
            try:
                datasets.register(self.repo_path, dict(
                    id=f'more_{number}', pipeline=self.pipeline.uuid, block=self.total_uuid,
                    output=f'output_{number}'))
            except Exception as error:
                errors.append(error)

        # Each its own output of one block, so none is refused as taken.
        with patch.object(datasets, 'validate',
                          lambda repo, entry: dict(entry, name=entry['id'], columns=None)):
            threads = [threading.Thread(target=register, args=(n,)) for n in range(1, 9)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
        self.assertEqual(errors, [])
        self.assertEqual(sorted(e['id'] for e in datasets.load(self.repo_path)),
                         ['first_one'] + [f'more_{n}' for n in range(1, 9)])
