"""
A trigger's runs list groups each run with its retries (runs of the same execution date).
A page past the last run failed (results[0] of no results). A run's detail has its LLM calls
and its trace link.
"""
from datetime import datetime

from mage_ai.api.operations import constants
from mage_ai.data_preparation.models.triggers import ScheduleType
from mage_ai.orchestration.db.models.schedules import PipelineRun, PipelineSchedule
from mage_ai.tests.api.operations.test_base import BaseApiTestCase
from mage_ai.tests.factory import create_pipeline, create_user


class PipelineRunGroupingTests(BaseApiTestCase):
    async def runs(self, schedule, user, **meta):
        response = await self.build_operation(
            action=constants.LIST,
            resource='pipeline_runs',
            resource_parent='pipeline_schedules',
            resource_parent_id=schedule.id,
            meta=meta,
            user=user,
        ).execute()
        self.assertNotIn('error', response, response)
        return [run['id'] for run in response['pipeline_runs']]

    async def test_a_page_past_the_last_run_is_empty(self):
        user = create_user(email=self.faker.email(), roles=1)
        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        schedule = PipelineSchedule.create(
            name='grouping', pipeline_uuid=pipeline.uuid, schedule_type=ScheduleType.API,
        )
        dated = [
            PipelineRun.create(
                pipeline_schedule_id=schedule.id,
                pipeline_uuid=pipeline.uuid,
                execution_date=datetime(2026, 1, 1, hour),
            )
            for hour in (1, 2)
        ]
        undated = PipelineRun.create(
            pipeline_schedule_id=schedule.id, pipeline_uuid=pipeline.uuid,
        )
        undated.update(execution_date=None)

        listed = await self.runs(schedule, user)
        self.assertEqual(sorted(listed), sorted([r.id for r in dated] + [undated.id]))
        self.assertEqual(await self.runs(schedule, user, _limit=2, _offset=10), [])

    async def test_every_run_is_on_one_page(self):
        """
        Grouping took in the row past the page, then dropped the page's last row: the last
        date's runs were cut, and the next page, starting inside that date, left it out.
        """
        user = create_user(email=self.faker.email(), roles=1)
        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        schedule = PipelineSchedule.create(
            name='retries', pipeline_uuid=pipeline.uuid, schedule_type=ScheduleType.API,
        )
        # A run, a run with two retries, a run with a retry, a run.
        runs = [
            PipelineRun.create(
                pipeline_schedule_id=schedule.id,
                pipeline_uuid=pipeline.uuid,
                execution_date=datetime(2026, 1, 1, hour),
            ).id
            for hour, count in ((1, 1), (2, 3), (3, 2), (4, 1))
            for _ in range(count)
        ]
        shown = []
        for offset in range(0, len(runs) + 2, 2):
            shown += await self.runs(schedule, user, _limit=2, _offset=offset)
        self.assertEqual(sorted(shown), sorted(runs))


    async def test_runs_without_an_execution_date_are_paged(self):
        """Runs without an execution date are paged like the others: the grouping by date
        matches them with IS NULL (checked while measuring 100,000 runs)."""
        user = create_user(email=self.faker.email(), roles=1)
        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        schedule = PipelineSchedule.create(
            name='undated', pipeline_uuid=pipeline.uuid, schedule_type=ScheduleType.API,
        )
        runs = []
        for _ in range(3):
            run = PipelineRun.create(pipeline_schedule_id=schedule.id, pipeline_uuid=pipeline.uuid)
            run.update(execution_date=None)
            runs.append(run.id)
        runs.append(PipelineRun.create(
            pipeline_schedule_id=schedule.id,
            pipeline_uuid=pipeline.uuid,
            execution_date=datetime(2026, 1, 1, 1),
        ).id)
        shown = []
        for offset in range(0, len(runs) + 2, 2):
            shown += await self.runs(schedule, user, _limit=2, _offset=offset)
        self.assertEqual(sorted(shown), sorted(runs))


class PipelineRunLLMUsageTests(BaseApiTestCase):
    async def detail(self, run, user, **meta):
        response = await self.build_operation(
            action=constants.DETAIL, resource='pipeline_runs', pk=run.id, user=user, meta=meta,
        ).execute()
        self.assertNotIn('error', response, response)
        return response['pipeline_run']

    async def test_a_run_shows_its_llm_calls_per_block_when_it_made_any(self):
        import sqlite3

        from mage_ai import llm_gateway

        user = create_user(email=self.faker.email(), roles=1)
        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        schedule = PipelineSchedule.create(
            name='llm', pipeline_uuid=pipeline.uuid, schedule_type=ScheduleType.API,
        )
        run, other = [
            PipelineRun.create(pipeline_schedule_id=schedule.id, pipeline_uuid=pipeline.uuid,
                               execution_date=datetime(2026, 1, 1, hour))
            for hour in (1, 2)
        ]
        self.assertIsNone((await self.detail(run, user))['llm_usage'])

        store = llm_gateway.store_dir(self.repo_path)
        store.mkdir(parents=True, exist_ok=True)
        self.addCleanup((store / 'llm.db').unlink)
        db = sqlite3.connect(store / 'llm.db')
        db.execute('CREATE TABLE llm_calls (at_ms INTEGER, run TEXT, pipeline TEXT, block TEXT, '
                   'model TEXT, route TEXT, prompt_tokens INTEGER, completion_tokens INTEGER, '
                   'cost_usd REAL, cached INTEGER, latency_ms INTEGER, status TEXT)')
        partition = run.execution_partition
        db.executemany('INSERT INTO llm_calls VALUES (0, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)', [
            (partition, pipeline.uuid, 'summarize', 'm', 'r', 100, 10, 0.5, 0, 'ok'),
            (partition, pipeline.uuid, 'summarize', 'm', 'cache:m', 0, 0, 0.0, 1, 'ok'),
            (partition, pipeline.uuid, 'classify', 'm', 'r', 50, 5, 0.25, 0, 'ok'),
            # A failed attempt costs nothing and is not a call the block got.
            (partition, pipeline.uuid, 'classify', 'm', 'r', 0, 0, 0.0, 0, 'error 503'),
        ])
        db.commit()
        db.close()

        usage = (await self.detail(run, user))['llm_usage']
        self.assertEqual(
            {k: usage[k] for k in ('calls', 'cached', 'prompt_tokens', 'completion_tokens')},
            dict(calls=3, cached=1, prompt_tokens=150, completion_tokens=15),
        )
        self.assertAlmostEqual(usage['cost_usd'], 0.75)
        self.assertEqual(usage['by_block']['summarize']['calls'], 2)
        self.assertEqual(list(usage['by_block']), ['classify', 'summarize'])
        self.assertIsNone((await self.detail(other, user))['llm_usage'])
        # The run page's format: the extras alone, without the block runs.
        extras = await self.detail(run, user, _format='with_trace_and_llm_usage')
        self.assertEqual(set(extras), {'id', 'llm_usage', 'trace_url'})
        self.assertEqual(extras['llm_usage']['calls'], 3)

    async def test_a_traced_run_links_its_trace(self):
        """I-795: the presenter set trace_url, and the detail format left it out."""
        from unittest.mock import patch

        user = create_user(email=self.faker.email(), roles=1)
        pipeline = create_pipeline(self.faker.unique.name(), self.repo_path)
        schedule = PipelineSchedule.create(
            name='traced', pipeline_uuid=pipeline.uuid, schedule_type=ScheduleType.API,
        )
        run = PipelineRun.create(pipeline_schedule_id=schedule.id, pipeline_uuid=pipeline.uuid)
        with patch('mage_ai.orchestration.traces.trace_url',
                   return_value='https://traces.example/trace/abc'):
            shown = await self.detail(run, user)
            extras = await self.detail(run, user, _format='with_trace_and_llm_usage')
        self.assertEqual(shown['trace_url'], 'https://traces.example/trace/abc')
        self.assertEqual(extras['trace_url'], 'https://traces.example/trace/abc')
