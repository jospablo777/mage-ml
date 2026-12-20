"""
Block run attempts: a worker's claim of a block run increments its attempt, and the
worker's status writes apply only while the block run is RUNNING in that attempt. A
worker the scheduler gave up on (crash reset, timeout, cancel, manual retry) can no
longer overwrite what happened since.
"""
from unittest.mock import patch

from mage_ai.orchestration import attempt_fence, fusion
from mage_ai.orchestration.db.models.schedules import BlockRun, PipelineRun
from mage_ai.orchestration.pipeline_scheduler import PipelineScheduler
from mage_ai.orchestration.pipeline_scheduler_original import run_block
from mage_ai.shared.retry import retry
from mage_ai.tests.base_test import AsyncDBTestCase, DBTestCase
from mage_ai.tests.factory import (
    create_pipeline_run_with_schedule,
    create_pipeline_with_blocks,
)


class BlockRunFencingTest(DBTestCase):
    def setUp(self):
        super().setUp()
        self.pipeline = create_pipeline_with_blocks(
            self.faker.unique.name(), self.repo_path,
        )
        self.pipeline_run = create_pipeline_run_with_schedule(
            pipeline_uuid=self.pipeline.uuid,
            status=PipelineRun.PipelineRunStatus.RUNNING,
        )
        self.pipeline_run.create_block_runs()
        self.block_run = BlockRun.get(
            pipeline_run_id=self.pipeline_run.id, block_uuid='block1',
        )

    def claim(self):
        return fusion.claim_block_run(self.block_run.id, self.pipeline_run.id)

    def worker(self, attempt: int) -> PipelineScheduler:
        scheduler = PipelineScheduler(self.pipeline_run)
        scheduler.attempts[self.block_run.id] = attempt
        return scheduler

    def current(self) -> BlockRun:
        self.block_run.refresh()
        return self.block_run

    def test_each_claim_increments_the_attempt_and_only_one_worker_wins(self):
        first = self.claim()
        self.assertEqual(first, 1)
        self.assertIsNone(self.claim(), 'A RUNNING block run cannot be claimed again.')
        self.block_run.update(status=BlockRun.BlockRunStatus.INITIAL)
        self.assertEqual(self.claim(), 2)
        self.assertEqual(self.current().status, BlockRun.BlockRunStatus.RUNNING)

    def test_a_worker_whose_block_run_was_reset_and_claimed_again_records_nothing(self):
        old = self.worker(self.claim())
        # The scheduler found the worker lost and a new worker claimed the block run.
        self.block_run.update(status=BlockRun.BlockRunStatus.INITIAL)
        new_attempt = self.claim()

        old.on_block_complete_without_schedule('block1', metrics=dict(rows=1))
        old.on_block_failure('block1', error=dict(error='late', message='late'))

        current = self.current()
        self.assertEqual(current.status, BlockRun.BlockRunStatus.RUNNING)
        self.assertEqual(current.attempt, new_attempt)
        self.assertNotIn('error', current.metrics or {})

        self.worker(new_attempt).on_block_complete_without_schedule('block1')
        self.assertEqual(self.current().status, BlockRun.BlockRunStatus.COMPLETED)

    def test_late_results_after_a_timeout_or_a_cancel_are_discarded(self):
        for final in (BlockRun.BlockRunStatus.FAILED, BlockRun.BlockRunStatus.CANCELLED):
            with self.subTest(final=final):
                self.block_run.update(status=BlockRun.BlockRunStatus.QUEUED, metrics=None)
                worker = self.worker(self.claim())
                self.block_run.update(status=final)

                worker.on_block_complete_without_schedule('block1')

                self.assertEqual(self.current().status, final)

    def test_a_queued_job_does_not_start_a_block_run_that_was_cancelled(self):
        self.block_run.update(status=BlockRun.BlockRunStatus.CANCELLED)
        with patch(
            'mage_ai.orchestration.pipeline_scheduler_original.ExecutorFactory'
            '.get_block_executor',
        ) as executor:
            result = run_block(
                self.pipeline_run.id, self.block_run.id, {}, {}, claim=True,
            )
        self.assertEqual(result, {})
        executor.assert_not_called()
        self.assertEqual(self.current().status, BlockRun.BlockRunStatus.CANCELLED)

    def test_a_superseded_stage_neither_completes_nor_claims_the_next_block_run(self):
        attempt = self.claim()
        next_run = BlockRun.get(pipeline_run_id=self.pipeline_run.id, block_uuid='block2')
        self.block_run.update(status=BlockRun.BlockRunStatus.INITIAL)
        self.claim()

        recorded, next_attempt = fusion.complete_and_claim(
            self.block_run.id, next_run.id, self.pipeline_run.id, attempt=attempt,
        )

        self.assertFalse(recorded)
        self.assertIsNone(next_attempt)
        self.assertEqual(self.current().status, BlockRun.BlockRunStatus.RUNNING)
        next_run.refresh()
        self.assertEqual(next_run.status, BlockRun.BlockRunStatus.INITIAL)

        recorded, next_attempt = fusion.complete_and_claim(
            self.block_run.id, next_run.id, self.pipeline_run.id,
            attempt=self.current().attempt,
        )
        self.assertTrue(recorded)
        self.assertEqual(next_attempt, 1)


class CompletionThroughLocksTest(DBTestCase):
    """
    L-224: a fused stage's export ran, then recording its completion met "database is
    locked" (SQLite's 5 s busy timeout) and raised. The block run stayed RUNNING, the
    crash check found no job, and the export ran again: its rows were written twice.
    """

    def setUp(self):
        super().setUp()
        pipeline = create_pipeline_with_blocks(self.faker.unique.name(), self.repo_path)
        self.pipeline_run = create_pipeline_run_with_schedule(
            pipeline_uuid=pipeline.uuid, status=PipelineRun.PipelineRunStatus.RUNNING,
        )
        self.pipeline_run.create_block_runs()
        self.block_run = BlockRun.get(pipeline_run_id=self.pipeline_run.id, block_uuid='block1')
        self.attempt = fusion.claim_block_run(self.block_run.id, self.pipeline_run.id)
        sleeper = patch.object(fusion.time, 'sleep')
        self.sleeps = sleeper.start()
        self.addCleanup(sleeper.stop)

    def failing(self, times, error=None):
        import sqlalchemy

        from mage_ai.orchestration.db import db_connection

        real = db_connection.session.execute
        failures = dict(left=times)

        def execute(statement, *args, **kwargs):
            if failures['left'] and 'UPDATE block_run' in str(statement):
                failures['left'] -= 1
                raise error or sqlalchemy.exc.OperationalError(
                    'UPDATE block_run', {}, Exception('database is locked'))
            return real(statement, *args, **kwargs)

        return patch.object(db_connection.session, 'execute', side_effect=execute)

    def test_a_completion_that_meets_a_lock_is_recorded_once_it_is_free(self):
        with self.failing(times=3):
            recorded, _ = fusion.complete_and_claim(
                self.block_run.id, None, self.pipeline_run.id, attempt=self.attempt,
            )
        self.assertTrue(recorded)
        self.block_run.refresh()
        self.assertEqual(self.block_run.status, BlockRun.BlockRunStatus.COMPLETED)
        self.assertEqual(self.sleeps.call_count, 3)

    def test_the_session_is_rolled_back_before_each_retry(self):
        from mage_ai.orchestration.db import db_connection

        real_rollback = db_connection.session.rollback
        with patch.object(db_connection.session, 'rollback', wraps=real_rollback) as rollback, \
                self.failing(times=1):
            recorded, _ = fusion.complete_and_claim(
                self.block_run.id, None, self.pipeline_run.id, attempt=self.attempt,
            )
        self.assertTrue(recorded)
        self.assertGreaterEqual(rollback.call_count, 1)

    def test_each_retry_is_logged_and_giving_up_says_what_may_repeat(self):
        import sqlalchemy

        with self.assertLogs('mage_ai.orchestration.db.patience', level='WARNING') as logs, \
                self.failing(times=1):
            fusion.complete_and_claim(
                self.block_run.id, None, self.pipeline_run.id, attempt=self.attempt,
            )
        self.assertIn(f'BlockRun {self.block_run.id}', logs.output[0])
        self.assertIn('database is locked', logs.output[0])

        clock = iter(range(0, 10_000, 30))
        with self.assertLogs('mage_ai.orchestration.db.patience', level='ERROR') as logs, \
                patch.object(fusion.time, 'monotonic', side_effect=lambda: next(clock)), \
                self.failing(times=1_000):
            with self.assertRaises(sqlalchemy.exc.OperationalError):
                fusion.complete_and_claim(
                    self.block_run.id, None, self.pipeline_run.id, attempt=self.attempt,
                )
        errors = [line for line in logs.output if line.startswith('ERROR')]
        self.assertEqual(len(errors), 1)
        self.assertIn('does not run again', errors[0])

    def test_another_error_is_raised_at_once(self):
        with self.failing(times=1, error=ValueError('not a lock')):
            with self.assertRaises(ValueError):
                fusion.complete_and_claim(
                    self.block_run.id, None, self.pipeline_run.id, attempt=self.attempt,
                )
        self.assertEqual(self.sleeps.call_count, 0)

    def test_the_tries_end(self):
        import sqlalchemy

        clock = iter(range(0, 10_000, 30))
        with patch.object(fusion.time, 'monotonic', side_effect=lambda: next(clock)), \
                self.failing(times=1_000):
            with self.assertRaises(sqlalchemy.exc.OperationalError):
                fusion.complete_and_claim(
                    self.block_run.id, None, self.pipeline_run.id, attempt=self.attempt,
                )
        self.block_run.refresh()
        self.assertEqual(self.block_run.status, BlockRun.BlockRunStatus.RUNNING)


class RetryStopsRunningJobsTest(AsyncDBTestCase):
    async def test_retrying_a_running_block_run_stops_its_job_and_resets_it(self):
        from mage_ai.api.operations.base import BaseOperation
        from mage_ai.api.operations.constants import OperationType
        from mage_ai.tests.factory import create_user

        pipeline = create_pipeline_with_blocks(self.faker.unique.name(), self.repo_path)
        pipeline_run = create_pipeline_run_with_schedule(
            pipeline_uuid=pipeline.uuid, status=PipelineRun.PipelineRunStatus.FAILED,
        )
        pipeline_run.create_block_runs()
        running = BlockRun.get(pipeline_run_id=pipeline_run.id, block_uuid='block1')
        fusion.claim_block_run(running.id, pipeline_run.id) or running.update(
            status=BlockRun.BlockRunStatus.RUNNING,
        )

        with patch('mage_ai.orchestration.job_manager.get_job_manager') as manager:
            response = await BaseOperation(
                action=OperationType.UPDATE,
                pk=pipeline_run.id,
                payload=dict(pipeline_run=dict(pipeline_run_action='retry_blocks')),
                resource='pipeline_runs',
                user=create_user(_owner=True),
            ).execute()

        self.assertIsNone(response.get('error'), response)
        manager.return_value.kill_block_run_job.assert_any_call(running.id)
        running.refresh()
        self.assertEqual(running.status, BlockRun.BlockRunStatus.INITIAL)


class StaleOutputsTest(DBTestCase):
    """I-277: a worker superseded while its block ran does not write the block's outputs."""

    def setUp(self):
        super().setUp()
        self.pipeline = create_pipeline_with_blocks(
            self.faker.unique.name(), self.repo_path,
        )
        self.pipeline_run = create_pipeline_run_with_schedule(
            pipeline_uuid=self.pipeline.uuid,
            status=PipelineRun.PipelineRunStatus.RUNNING,
        )
        self.pipeline_run.create_block_runs()
        self.block_run = BlockRun.get(
            pipeline_run_id=self.pipeline_run.id, block_uuid='block1',
        )

    def write_block(self, body: str) -> None:
        block = self.pipeline.get_block('block1')
        with open(block.file_path, 'w') as file:
            file.write(
                'from mage_ai.orchestration import fusion\n'
                'from mage_ai.orchestration.db.models.schedules import BlockRun\n\n\n'
                '@data_loader\n'
                'def load(*args, **kwargs):\n'
                f'{body}'
                "    return {'value': [1, 2, 3]}\n"
            )

    def outputs(self):
        return self.pipeline.get_block('block1').output_variables(
            execution_partition=self.pipeline_run.execution_partition,
        )

    def test_the_current_attempt_writes_its_outputs(self):
        self.write_block('')

        run_block(self.pipeline_run.id, self.block_run.id, {}, {}, claim=True)

        self.block_run.refresh()
        self.assertEqual(self.block_run.status, BlockRun.BlockRunStatus.COMPLETED)
        self.assertEqual(self.outputs(), ['output_0'])

    def test_a_worker_reset_and_claimed_again_while_running_writes_nothing(self):
        # While the block runs, the scheduler gives up on this worker and another claims
        # the block run.
        self.write_block(
            f'    BlockRun.get_by_id({self.block_run.id}).update(status=BlockRun.BlockRunStatus.INITIAL)\n'  # noqa: E501
            f'    fusion.claim_block_run({self.block_run.id}, {self.pipeline_run.id})\n'
        )

        with patch('mage_ai.data_preparation.executors.block_executor.BlockExecutor'
                   '.execute_callback') as callbacks:
            with self.assertRaises(attempt_fence.SupersededAttempt):
                run_block(self.pipeline_run.id, self.block_run.id, {}, {}, claim=True)

        self.block_run.refresh()
        self.assertEqual(self.block_run.status, BlockRun.BlockRunStatus.RUNNING)
        self.assertEqual(self.block_run.attempt, 2)
        self.assertNotIn('error', self.block_run.metrics or {})
        self.assertEqual(self.outputs(), [])
        callbacks.assert_not_called()

    def test_superseded_writes_are_not_retried(self):
        calls = []

        @retry(retries=3, delay=0)
        def write():
            calls.append(1)
            raise attempt_fence.SupersededAttempt('superseded')

        with self.assertRaises(attempt_fence.SupersededAttempt):
            write()
        self.assertEqual(len(calls), 1)

    def test_outside_a_claimed_attempt_writes_are_not_checked(self):
        with patch.object(attempt_fence, 'current_attempt') as current:
            attempt_fence.check()
            with attempt_fence.holding(self.block_run.id, None):
                attempt_fence.check()
        current.assert_not_called()


class DatabaseOutageTest(DBTestCase):
    """
    L-278: the metadata database stopped while a block ran. The block's function finished,
    then the fence check before its output write (I-277) raised OperationalError: the block
    counted as failed, the failure could not be recorded either, the block run stayed
    RUNNING, and once the database was back the crash check ran the block again in full.
    The worker now waits for the database before it records anything.
    """

    def setUp(self):
        super().setUp()
        self.pipeline = create_pipeline_with_blocks(
            self.faker.unique.name(), self.repo_path,
        )
        self.pipeline_run = create_pipeline_run_with_schedule(
            pipeline_uuid=self.pipeline.uuid,
            status=PipelineRun.PipelineRunStatus.RUNNING,
        )
        self.pipeline_run.create_block_runs()
        self.block_run = BlockRun.get(
            pipeline_run_id=self.pipeline_run.id, block_uuid='block1',
        )
        sleeper = patch('time.sleep')
        self.sleeps = sleeper.start()
        self.addCleanup(sleeper.stop)

    @staticmethod
    def unreachable():
        import sqlalchemy

        return sqlalchemy.exc.OperationalError(
            'SELECT', {}, Exception('connection to server failed: Connection refused'),
        )

    def down_for(self, times: int, when):
        """The session's queries that match when() fail `times` times."""
        from mage_ai.orchestration.db import db_connection

        real = db_connection.session.query
        left = dict(times=times)

        def query(*entities, **kwargs):
            if left['times'] and when(entities):
                left['times'] -= 1
                raise self.unreachable()
            return real(*entities, **kwargs)

        return patch.object(db_connection.session, 'query', side_effect=query)

    def test_the_check_before_the_output_write_waits_for_the_database(self):
        block = self.pipeline.get_block('block1')
        with open(block.file_path, 'w') as file:
            file.write(
                '@data_loader\n'
                'def load(*args, **kwargs):\n'
                "    return {'value': [1, 2, 3]}\n"
            )
        with self.down_for(12, lambda entities: any(e is BlockRun.attempt for e in entities)):
            run_block(self.pipeline_run.id, self.block_run.id, {}, {}, claim=True)

        self.block_run.refresh()
        self.assertEqual(self.block_run.status, BlockRun.BlockRunStatus.COMPLETED)
        self.assertEqual(
            block.output_variables(execution_partition=self.pipeline_run.execution_partition),
            ['output_0'],
        )

    def test_a_completion_waits_for_the_database(self):
        attempt = fusion.claim_block_run(self.block_run.id, self.pipeline_run.id)
        worker = PipelineScheduler(self.pipeline_run)
        worker.attempts[self.block_run.id] = attempt

        with patch.object(
            BlockRun, 'update_if_attempt', side_effect=[self.unreachable()] * 12 + [True],
        ):
            worker.on_block_complete_without_schedule('block1', metrics=dict(rows=1))

    def test_a_completion_whose_write_landed_before_the_connection_dropped_is_recorded(self):
        attempt = fusion.claim_block_run(self.block_run.id, self.pipeline_run.id)
        worker = PipelineScheduler(self.pipeline_run)
        worker.attempts[self.block_run.id] = attempt
        real = BlockRun.update_if_attempt.__func__
        calls = dict(n=0)

        def lands_then_drops(cls, *args, **kwargs):
            calls['n'] += 1
            if calls['n'] == 1:
                real(cls, *args, **kwargs)
                raise self.unreachable()
            return real(cls, *args, **kwargs)

        with patch.object(BlockRun, 'update_if_attempt', classmethod(lands_then_drops)), \
                patch.object(worker.logger, 'warning') as warning, \
                patch.object(worker.logger, 'info') as info:
            worker.on_block_complete_without_schedule('block1')
        self.assertEqual(self.current_status(), BlockRun.BlockRunStatus.COMPLETED)
        self.assertFalse(
            [c for c in warning.call_args_list if 'superseded' in str(c)],
            'A completion the database already holds is not a superseded attempt.',
        )
        self.assertTrue([c for c in info.call_args_list if 'completes' in str(c)])

    def test_the_wait_ends_and_other_errors_are_raised_at_once(self):
        from mage_ai.orchestration.db import patience

        with self.assertRaises(ValueError):
            patience.patiently(lambda: (_ for _ in ()).throw(ValueError('no')), 'a test')
        self.assertEqual(self.sleeps.call_count, 0)

        clock = iter(range(0, 100_000, 60))
        with patch.object(patience.time, 'monotonic', side_effect=lambda: next(clock)):
            with self.assertRaises(Exception) as raised:
                patience.patiently(
                    lambda: (_ for _ in ()).throw(self.unreachable()), 'a test',
                )
        self.assertIn('Connection refused', str(raised.exception))

    def current_status(self):
        self.block_run.refresh()
        return self.block_run.status

    def test_the_wait_is_logged_when_it_starts_and_when_the_database_answers(self):
        from mage_ai.orchestration.db import patience

        results = iter([self.unreachable(), self.unreachable(), self.unreachable(), 'done'])

        def statement():
            result = next(results)
            if isinstance(result, Exception):
                raise result
            return result

        with self.assertLogs(patience.logger, level='WARNING') as logs:
            self.assertEqual(patience.patiently(statement, 'BlockRun 7: a test'), 'done')
        self.assertEqual(len(logs.output), 2, logs.output)
        self.assertIn('BlockRun 7: a test', logs.output[0])
        self.assertIn('Waiting for it until', logs.output[0])
        self.assertIn('MAGE_DATABASE_OUTAGE_SECONDS', logs.output[0])
        self.assertIn('answers again', logs.output[1])

    def test_a_worker_that_waited_too_long_fails_its_block_run_which_runs_once(self):
        """
        The database stays away past MAGE_DATABASE_OUTAGE_SECONDS: the worker gives up, and
        once the database is back the crash check fails the block run with the outage,
        in place of running the block again.
        """
        import builtins

        import sqlalchemy

        from mage_ai.orchestration.db import db_connection, patience
        from mage_ai.orchestration.job_manager import get_job_manager

        count_path = f'{self.repo_path}/block1_executions.txt'
        block = self.pipeline.get_block('block1')
        with open(block.file_path, 'w') as file:
            file.write(
                'import builtins\n\n\n'
                '@data_loader\n'
                'def load(*args, **kwargs):\n'
                f"    with open('{count_path}', 'a') as file:\n"
                "        file.write('ran\\n')\n"
                "    builtins._mage_test_database['down'] = True\n"
                "    return {'value': [1, 2, 3]}\n"
            )
        builtins._mage_test_database = dict(down=False)
        self.addCleanup(delattr, builtins, '_mage_test_database')

        def refuse(*args, **kwargs):
            if builtins._mage_test_database['down']:
                raise self.unreachable()

        block_run_id = self.block_run.id
        bind = db_connection.session.get_bind()
        sqlalchemy.event.listen(bind, 'before_cursor_execute', refuse)
        self.addCleanup(sqlalchemy.event.remove, bind, 'before_cursor_execute', refuse)
        self.addCleanup(patience.clear_outage_note, self.block_run.id)
        self.addCleanup(patience._given_up.discard, self.block_run.id)

        with patch.dict('os.environ', {patience.OUTAGE_ENV: '1'}):
            try:
                run_block(self.pipeline_run.id, self.block_run.id, {}, {}, claim=True)
            except Exception:
                pass
        self.assertIsNotNone(patience.outage_note(block_run_id))

        # The database is back; the worker is gone.
        builtins._mage_test_database['down'] = False
        db_connection.session.rollback()
        self.assertEqual(self.current_status(), BlockRun.BlockRunStatus.RUNNING)
        with patch.object(get_job_manager(), 'has_block_run_job', return_value=False):
            scheduler = PipelineScheduler(self.pipeline_run)
            crashed = scheduler._PipelineScheduler__fetch_crashed_block_runs()

        self.assertEqual(crashed, [])
        self.block_run.refresh()
        self.assertEqual(self.block_run.status, BlockRun.BlockRunStatus.FAILED)
        self.assertIn('metadata database could not be reached', str(self.block_run.metrics))
        self.assertIsNone(patience.outage_note(self.block_run.id))
        with open(count_path) as file:
            self.assertEqual(file.read().count('ran'), 1)


class DatabaseOutageNotesTest(DBTestCase):
    """L-278 review: the outage note belongs to one attempt, and permanent errors do not wait."""

    def setUp(self):
        super().setUp()
        self.pipeline = create_pipeline_with_blocks(
            self.faker.unique.name(), self.repo_path,
        )
        self.pipeline_run = create_pipeline_run_with_schedule(
            pipeline_uuid=self.pipeline.uuid,
            status=PipelineRun.PipelineRunStatus.RUNNING,
        )
        self.pipeline_run.create_block_runs()
        self.block_run = BlockRun.get(
            pipeline_run_id=self.pipeline_run.id, block_uuid='block1',
        )
        self.block_run_id = self.block_run.id
        sleeper = patch('time.sleep')
        self.sleeps = sleeper.start()
        self.addCleanup(sleeper.stop)
        from mage_ai.orchestration.db import patience

        self.patience = patience
        self.addCleanup(patience.clear_outage_note, self.block_run_id)
        for attempt in (None, 1, 2):
            self.addCleanup(patience._given_up.discard, (self.block_run_id, attempt))

    def refuse_everything(self):
        import sqlalchemy

        from mage_ai.orchestration.db import db_connection

        def refuse(*args, **kwargs):
            raise sqlalchemy.exc.OperationalError(
                'SELECT', {}, Exception('connection to server failed: Connection refused'),
            )

        bind = db_connection.session.get_bind()
        sqlalchemy.event.listen(bind, 'before_cursor_execute', refuse)
        return lambda: sqlalchemy.event.remove(bind, 'before_cursor_execute', refuse)

    def test_a_completion_in_a_worker_that_read_its_pipeline_run_fresh_leaves_a_note(self):
        import sqlalchemy

        from mage_ai.orchestration.db import db_connection

        attempt = fusion.claim_block_run(self.block_run_id, self.pipeline_run.id)
        pipeline_run_id = self.pipeline_run.id
        db_connection.session.expire_all()
        fresh = db_connection.session.get(PipelineRun, pipeline_run_id)
        worker = PipelineScheduler(fresh)
        self.patience.notes_folder()

        restore = self.refuse_everything()
        try:
            with patch.dict('os.environ', {self.patience.OUTAGE_ENV: '1'}), \
                    attempt_fence.holding(self.block_run_id, attempt):
                with self.assertRaises(sqlalchemy.exc.OperationalError):
                    worker.on_block_complete('block1')
        finally:
            restore()
            db_connection.session.rollback()
        note = self.patience.outage_note(self.block_run_id)
        self.assertIsNotNone(note, 'The worker gave up and left no note.')
        self.assertEqual(note['attempt'], attempt)

    def test_a_note_of_an_earlier_attempt_does_not_fail_the_retried_block_run(self):
        from mage_ai.orchestration.job_manager import get_job_manager

        self.assertEqual(fusion.claim_block_run(self.block_run_id, self.pipeline_run.id), 1)
        self.patience.give_up(self.block_run_id, 1, 'a test', 600, Exception('refused'))
        # The database came back, the block run failed, and it was retried.
        self.block_run.update(status=BlockRun.BlockRunStatus.INITIAL)
        self.assertEqual(fusion.claim_block_run(self.block_run_id, self.pipeline_run.id), 2)

        with patch.object(get_job_manager(), 'has_block_run_job', return_value=False):
            scheduler = PipelineScheduler(self.pipeline_run)
            crashed = scheduler._PipelineScheduler__fetch_crashed_block_runs()

        self.assertEqual([b.id for b in crashed], [self.block_run_id])
        self.block_run.refresh()
        self.assertEqual(self.block_run.status, BlockRun.BlockRunStatus.INITIAL)
        self.assertIsNone(self.patience.outage_note(self.block_run_id))
        self.assertTrue(self.patience.outage_seconds() > 0)

    def test_a_retry_in_the_same_process_waits_again(self):
        self.patience.give_up(self.block_run_id, 1, 'a test', 600, Exception('refused'))
        results = iter([self.unreachable_error(), 'done'])

        def statement():
            result = next(results)
            if isinstance(result, Exception):
                raise result
            return result

        self.assertEqual(
            self.patience.patiently(statement, 'a test', block_run_id=self.block_run_id,
                                    attempt=2),
            'done',
        )

    @staticmethod
    def unreachable_error():
        import sqlalchemy

        return sqlalchemy.exc.OperationalError(
            'SELECT', {}, Exception('connection to server failed'),
        )

    def test_permanent_errors_are_raised_at_once(self):
        import sqlite3

        import sqlalchemy

        def operational(original):
            return sqlalchemy.exc.OperationalError('SELECT', {}, original)

        for original, waits in (
            (sqlite3.OperationalError('no such table: block_run'), False),
            (sqlite3.OperationalError('no such column: block_run.attempt'), False),
            (sqlite3.OperationalError('near "SELEC": syntax error'), False),
            (sqlite3.OperationalError('database is locked'), True),
            (sqlite3.OperationalError('unable to open database file'), True),
        ):
            with self.subTest(original=str(original)):
                self.assertEqual(self.patience.unreachable(operational(original)), waits)

        self.sleeps.reset_mock()
        with patch.dict('os.environ', {self.patience.OUTAGE_ENV: '2'}):
            with self.assertRaises(sqlalchemy.exc.OperationalError):
                self.patience.patiently(
                    lambda: (_ for _ in ()).throw(
                        operational(sqlite3.OperationalError('no such table: block_run')),
                    ),
                    'a test',
                )
        self.assertEqual(self.sleeps.call_count, 0)

    def test_mysql_errors_wait_by_their_number_whatever_their_class(self):
        """
        mysql-connector-python, mage-ml[mysql]'s driver, raises DatabaseError for a refused
        connection (2003) and a deadlock (1213): they waited for nothing before.
        """
        import sqlalchemy
        from mysql.connector import errors

        for errno, message, waits in (
            (2003, "Can't connect to MySQL server on '127.0.0.1:3306' (111)", True),
            (2013, 'Lost connection to MySQL server during query', True),
            (1213, 'Deadlock found when trying to get lock', True),
            (1205, 'Lock wait timeout exceeded', True),
            (1054, "Unknown column 'attempt' in 'field list'", False),
            (1146, "Table 'm.block_run' doesn't exist", False),
        ):
            original = errors.get_mysql_exception(errno, message)
            error = sqlalchemy.exc.DBAPIError.instance('SELECT', {}, original, errors.Error)
            with self.subTest(errno=errno, wrapped=type(error).__name__):
                self.assertEqual(self.patience.unreachable(error), waits)

    def test_pymysql_errors_wait_by_their_number(self):
        import sqlalchemy

        pymysql = self.import_or_skip('pymysql')
        for original, waits in (
            (pymysql.err.OperationalError(1054, "Unknown column 'attempt'"), False),
            (pymysql.err.OperationalError(2003, "Can't connect to MySQL server"), True),
            (pymysql.err.OperationalError(1213, 'Deadlock found'), True),
        ):
            error = sqlalchemy.exc.OperationalError('SELECT', {}, original)
            with self.subTest(original=str(original)):
                self.assertEqual(self.patience.unreachable(error), waits)

    def import_or_skip(self, name):
        import importlib

        try:
            return importlib.import_module(name)
        except ImportError:
            self.skipTest(f'{name} is not installed')

    def test_a_fused_completion_waits_through_a_dropped_connection(self):
        import sqlalchemy

        attempt = fusion.claim_block_run(self.block_run_id, self.pipeline_run.id)
        real = fusion._complete_and_claim
        errors = [sqlalchemy.exc.InterfaceError('UPDATE', {}, Exception('connection closed'))]

        def complete(*args, **kwargs):
            if errors:
                raise errors.pop()
            return real(*args, **kwargs)

        with patch.object(fusion, '_complete_and_claim', side_effect=complete):
            recorded, _ = fusion.complete_and_claim(
                self.block_run_id, None, self.pipeline_run.id, attempt=attempt,
            )
        self.assertTrue(recorded)
