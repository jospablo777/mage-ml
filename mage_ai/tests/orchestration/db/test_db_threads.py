"""
Threads that query the database for the server give their connection back after each task
(db/threads.py, I-919): each thread's session kept its read transaction and so a pooled
connection, and with the pool SQLite, MySQL and SQL Server get the server ran out, its
requests waiting 30 s and answering 500.
"""
import asyncio
import time
from pathlib import Path

from mage_ai.api.operations.base import BaseOperation
from mage_ai.api.operations.constants import OperationType
from mage_ai.data_preparation import datasets
from mage_ai.data_preparation.models.block import Block
from mage_ai.data_preparation.models.pipeline import Pipeline
from mage_ai.orchestration.db import db_connection, engine
from mage_ai.orchestration.db.models.oauth import User
from mage_ai.orchestration.db.models.schedules import PipelineSchedule
from mage_ai.orchestration.db.threads import ReleasingExecutor, release_connection
from mage_ai.tests.base_test import DBTestCase


class ReleasingExecutorTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.addCleanup(lambda: Path(self.repo_path, datasets.FILE).unlink(missing_ok=True))
        pipeline = Pipeline.create(self.faker.unique.name(), repo_path=self.repo_path)
        block = Block.create(f'{pipeline.uuid}_load', 'data_loader', self.repo_path,
                             pipeline=pipeline)
        datasets.register(self.repo_path, dict(id='threads_dataset', pipeline=pipeline.uuid,
                                               block=block.uuid))

    def many_details(self, executor, count):
        async def run():
            if executor is not None:
                asyncio.get_running_loop().set_default_executor(executor)
            started = time.monotonic()
            answers = await asyncio.gather(*[
                BaseOperation(action=OperationType.DETAIL, resource='datasets',
                              pk='threads_dataset', user=User(_owner=True)).execute()
                for _ in range(count)
            ])
            return answers, time.monotonic() - started

        return asyncio.run(run())

    def test_many_requests_at_once_do_not_run_the_pool_dry(self):
        executor = ReleasingExecutor(max_workers=24)
        self.addCleanup(executor.shutdown)
        answers, seconds = self.many_details(executor, 48)
        self.assertEqual([a for a in answers if 'error' in a], [])
        self.assertLess(seconds, 20)
        # Only the main thread's session keeps one.
        self.assertLessEqual(engine.pool.checkedout(), 1)

    def test_a_task_with_changes_not_written_is_left_alone(self):
        def task():
            schedule = PipelineSchedule(name='not written', pipeline_uuid='x')
            db_connection.session.add(schedule)
            return release_connection(), schedule in db_connection.session.new

        executor = ReleasingExecutor(max_workers=1)
        self.addCleanup(executor.shutdown)
        released, still_pending = executor.submit(task).result()
        self.assertFalse(released)
        self.assertTrue(still_pending)

    def test_what_a_task_returns_stays_usable(self):
        schedule = PipelineSchedule.create(name='kept', pipeline_uuid='keep_me')

        def task():
            return db_connection.session.get(PipelineSchedule, schedule.id)

        executor = ReleasingExecutor(max_workers=1)
        self.addCleanup(executor.shutdown)
        found = executor.submit(task).result()
        self.assertEqual((found.name, found.pipeline_uuid), ('kept', 'keep_me'))
