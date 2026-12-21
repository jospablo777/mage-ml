import shutil
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from mage_ai.orchestration.queue.config import QueueConfig
from mage_ai.orchestration.queue.process_queue import (
    JobStatus,
    ProcessQueue,
    QueueStatus,
)
from mage_ai.tests.base_test import TestCase


def run_block():
    print('test run block')


def use_polars(path):
    import polars as pl

    frame = pl.DataFrame({'k': [i % 7 for i in range(200_000)], 'v': range(200_000)})
    Path(path).write_text(str(frame.group_by('k').agg(pl.col('v').sum()).height))


def warm_polars():
    """Runs Polars' thread pool here, as a server that showed a Polars block's output."""
    import polars as pl

    pl.DataFrame({'k': [1, 2] * 100_000, 'v': range(200_000)}).group_by('k').sum()


def wait_for(path: Path, seconds: float) -> None:
    deadline = time.monotonic() + seconds
    while not path.exists() and time.monotonic() < deadline:
        time.sleep(0.2)


class ProcessQueueTests(TestCase):
    def setUp(self):
        queue_config = QueueConfig.load(config=dict(concurrency=100))
        self.queue = ProcessQueue(queue_config=queue_config)
        self.queue.start()

    def test_init(self):
        self.assertEqual(self.queue.size, 100)

    def test_stop_after_the_job_lists_manager_stopped(self):
        # A signal to the whole process group (Ctrl+C) stops the manager before the server's
        # own shutdown stops the queue: stop() raised ConnectionRefusedError and the server
        # exited with a traceback and code 1.
        self.queue.job_dict['job_1'] = 123456
        self.queue.mp_manager.shutdown()

        self.queue.stop()

        self.assertEqual(self.queue.status, QueueStatus.INACTIVE)

    @patch.object(ProcessQueue, '_ProcessQueue__is_process_alive')
    def test_clean_up_jobs(self, mock_pid_exists):
        mock_pid_exists.return_value = True

        self.queue.job_dict['block_run_1'] = JobStatus.QUEUED
        self.queue.job_dict['block_run_2'] = 100
        self.queue.job_dict['block_run_3'] = JobStatus.COMPLETED
        self.queue.job_dict['block_run_4'] = JobStatus.CANCELLED
        self.queue.clean_up_jobs()
        # queue is empty, thus 'block_run_1' is not in queue
        self.assertFalse('block_run_1' in self.queue.job_dict)
        self.assertEqual(self.queue.job_dict['block_run_2'], 100)
        self.assertFalse('block_run_3' in self.queue.job_dict)
        self.assertFalse('block_run_4' in self.queue.job_dict)

    @patch.object(ProcessQueue, 'start_worker_pool')
    @patch.object(ProcessQueue, '_ProcessQueue__is_process_alive')
    def test_has_job(self, mock_pid_exists, mock_start_worker_pool):
        mock_start_worker_pool.return_value = None
        mock_pid_exists.return_value = True

        self.queue.job_dict['block_run_1'] = JobStatus.QUEUED
        self.queue.job_dict['block_run_2'] = 100
        self.queue.job_dict['block_run_3'] = JobStatus.COMPLETED
        self.queue.job_dict['block_run_4'] = JobStatus.CANCELLED

        # Queue is empty, thus return False
        self.assertFalse(self.queue.has_job('block_run_1'))
        # After enqueueing the job, the has_job method returns True
        self.queue.enqueue('block_run_1', run_block)
        self.assertTrue(self.queue.has_job('block_run_1'))

        self.assertTrue(self.queue.has_job('block_run_2'))
        self.assertFalse(self.queue.has_job('block_run_3'))
        self.assertFalse(self.queue.has_job('block_run_4'))
        self.assertFalse(self.queue.has_job('block_run_5'))

        # Process not exists
        mock_pid_exists.return_value = False
        self.assertTrue(self.queue.has_job('block_run_1'))
        self.assertFalse(self.queue.has_job('block_run_2'))


class WorkerOwnershipTests(TestCase):
    """A job's pid counts as its worker only while that process is under the pool."""

    def setUp(self):
        self.queue = ProcessQueue(queue_config=QueueConfig.load(config=dict(concurrency=1)))
        self.alive = self.queue._ProcessQueue__is_process_alive

    def test_a_pid_reused_by_a_process_outside_the_pool_is_not_the_worker(self):
        import os
        from types import SimpleNamespace

        # This test process stands in for a worker; its parent stands in for the pool.
        self.queue.worker_pool_proc = SimpleNamespace(pid=os.getppid())
        self.assertTrue(self.alive(os.getpid()))
        # The same pid under another parent: a reused pid, not this queue's worker.
        self.queue.worker_pool_proc = SimpleNamespace(pid=2**22 + 17)
        self.assertFalse(self.alive(os.getpid()))
        self.assertFalse(self.alive(2**22 + 19), 'A pid with no process is dead.')

    def test_kill_job_leaves_a_process_that_is_not_its_worker_alone(self):
        import os
        from types import SimpleNamespace

        self.queue.worker_pool_proc = SimpleNamespace(pid=2**22 + 17)
        self.queue.job_dict['block_run_7'] = os.getppid()
        with patch(
            'mage_ai.orchestration.queue.process_queue._kill_process_tree',
        ) as kill:
            self.queue.kill_job('block_run_7')
        kill.assert_not_called()
        self.assertEqual(self.queue.job_dict['block_run_7'], JobStatus.CANCELLED)


class ProcessQueueRaceTests(TestCase):
    """Races the scheduler soak test found in the process queue."""

    def setUp(self):
        self.queue = ProcessQueue(queue_config=QueueConfig.load(config=dict(concurrency=2)))
        self.queue.start()

    @patch.object(ProcessQueue, 'start_worker_pool')
    def test_a_job_enqueued_just_before_clean_up_is_kept(self, _):
        """
        Queue.empty() reported an empty queue right after put, and clean_up_jobs, which
        runs right after the scheduler enqueues, deleted the job.
        """
        with patch.object(self.queue.queue, 'empty', return_value=True):
            self.queue.enqueue('block_run_1', run_block)
            self.queue.clean_up_jobs()

            self.assertEqual(self.queue.job_dict['block_run_1'], JobStatus.QUEUED)
            self.assertTrue(self.queue.has_job('block_run_1'))

    @patch.object(ProcessQueue, 'start_worker_pool')
    def test_a_lost_queued_job_is_released_after_the_grace_period(self, _):
        with patch.object(self.queue.queue, 'empty', return_value=True):
            self.queue.enqueue('block_run_1', run_block)
            self.queue.queued_at['block_run_1'] -= 120

            self.assertFalse(self.queue.has_job('block_run_1'))

    @patch.object(ProcessQueue, 'start_worker_pool')
    def test_the_status_is_set_before_the_job_is_queued(self, _):
        """A worker that took the job before its status was set raised KeyError."""
        statuses = []
        with patch.object(
            self.queue.queue, 'put',
            side_effect=lambda item: statuses.append(self.queue.job_dict.get(item[0])),
        ):
            self.queue.enqueue('block_run_1', run_block)

        self.assertEqual(statuses, [JobStatus.QUEUED])

    def test_the_worker_pool_gets_picklable_arguments(self):
        """
        The worker pool received the Redis client, which holds locks. With spawn or
        forkserver its arguments are pickled, so the pool failed to start.
        """
        import pickle

        from mage_ai.orchestration.queue import process_queue

        self.queue.redis_url = 'redis://localhost:6379/0'
        with patch.object(process_queue.PROCESS_CONTEXT, 'Process') as process:
            self.queue.start_worker_pool()

        args = process.call_args.kwargs['args']
        self.assertIn('redis://localhost:6379/0', args)
        pickle.dumps(args[2:])

    def test_clean_up_starts_a_worker_pool_for_waiting_jobs(self):
        """A job put while the pool exited waited for the next enqueue."""
        with patch.object(self.queue.queue, 'empty', return_value=False), \
                patch.object(ProcessQueue, 'is_worker_pool_alive', return_value=False), \
                patch.object(ProcessQueue, 'start_worker_pool') as start:
            self.queue.clean_up_jobs()

        start.assert_called_once()


class ExitedPool:
    """A worker pool process that has exited with `exitcode`."""

    def __init__(self, exitcode):
        self.exitcode = exitcode

    def is_alive(self):
        return False


class WorkerPoolRestartTests(TestCase):
    """
    A worker pool that died before it took a job (its database emptied under a test run)
    was started again at every check, every two seconds, for good (OBS-1). It now waits
    longer after each exit with an error, and says so.
    """

    def setUp(self):
        super().setUp()
        self.queue = ProcessQueue(queue_config=QueueConfig.load(config=dict(concurrency=1)))

    def checks(self, exitcode, seconds):
        starts = []

        def start(queue):
            starts.append(time.monotonic())
            queue.worker_pool_proc = ExitedPool(exitcode)

        with patch.object(self.queue.queue, 'empty', return_value=False), \
                patch.object(ProcessQueue, 'start_worker_pool', start), \
                patch.object(ProcessQueue, '_print') as printed:
            deadline = time.monotonic() + seconds
            while time.monotonic() < deadline:
                self.queue.clean_up_jobs()
                time.sleep(0.05)
        return starts, ' '.join(str(c) for c in printed.call_args_list)

    def test_a_pool_that_exits_with_an_error_is_started_again_less_often(self):
        starts, printed = self.checks(exitcode=3, seconds=1.5)
        # The first start, then none until two seconds after the exit.
        self.assertEqual(len(starts), 1, starts)
        self.assertIn('exited with code 3', printed)
        self.assertIn('starts again in 2 s', printed)

    def test_a_pool_that_ended_idle_starts_at_once_for_waiting_jobs(self):
        starts, _ = self.checks(exitcode=0, seconds=0.5)
        self.assertGreater(len(starts), 1)


class FakeRedis:
    def __init__(self):
        self.values = {}
        self.expiries = {}

    def set(self, key, value, ex=None):
        self.values[key] = value
        self.expiries[key] = ex
        return True

    def get(self, key):
        return self.values.get(key)

    def delete(self, key):
        self.values.pop(key, None)
        self.expiries.pop(key, None)


class ProcessQueueLivenessTests(TestCase):
    """How scheduler processes that share Redis see each other's jobs."""

    def setUp(self):
        self.queue = ProcessQueue(queue_config=QueueConfig.load(config=dict(concurrency=2)))
        self.queue.redis_client = FakeRedis()
        self.queue.start()

    @patch.object(ProcessQueue, 'start_worker_pool')
    def test_liveness_expires_in_30_seconds(self, _):
        """It expired in 300, so a crashed scheduler's runs waited 5 minutes to run again."""
        from mage_ai.orchestration.queue import process_queue

        self.queue.enqueue('block_run_1', run_block)

        self.assertEqual(process_queue.LIVENESS_TIMEOUT_SECONDS, 30)
        self.assertEqual(self.queue.redis_client.expiries[self.queue.client_id], 30)

    def test_jobs_of_a_scheduler_that_died_are_not_running(self):
        redis = self.queue.redis_client
        job_key = f'{self.queue.redis_namespace}:block_run_1'
        redis.set(job_key, 'other_client')
        redis.set('other_client', '1', ex=30)
        self.assertTrue(self.queue.has_job('block_run_1'))

        # The other process died; its liveness key expired.
        redis.delete('other_client')

        self.assertFalse(self.queue.has_job('block_run_1'))

    def test_kill_requests_outlive_the_liveness_key(self):
        """The process that runs the job checks for a kill request on its next tick."""
        self.queue.kill_job('block_run_1')

        kill_key = f'{self.queue.redis_namespace}:kill_job_block_run_1'
        self.assertEqual(self.queue.redis_client.expiries[kill_key], 300)

    @patch.object(ProcessQueue, 'start_worker_pool')
    def test_stop_releases_the_liveness_key(self, _):
        self.queue.enqueue('block_run_1', run_block)

        self.queue.stop()

        self.assertIsNone(self.queue.redis_client.get(self.queue.client_id))



class WorkerPoolTests(TestCase):
    def run_pool(self, jobs, size):
        """
        Runs the pool with fake workers that stay alive for two pool loops; returns the
        jobs started and the pool size at each loop.
        """
        import queue as queue_module

        from mage_ai.orchestration.queue import process_queue

        started = []

        class FakeWorker:
            def __init__(self, job, job_dict, **kwargs):
                self.job = job
                self.checks = 0

            def start(self):
                started.append(self.job[0])

            def is_alive(self):
                self.checks += 1
                return self.checks <= 2

        queue = queue_module.Queue()
        for job_id in jobs:
            queue.put([job_id, run_block, (), {}])
        # The pool runs in the test process here: no parent watcher, which would outlive
        # the test.
        with patch.object(process_queue, 'Worker', FakeWorker), \
                patch.object(process_queue, 'exit_with_parent'), \
                patch.object(process_queue.time, 'sleep'), \
                patch('builtins.print') as printed:
            process_queue.poll_job_and_execute(queue, size, {}, None, None)
        sizes = [
            int(call.args[0].rsplit(': ', 1)[1]) for call in printed.call_args_list
            if 'Worker pool size' in str(call.args[0])
        ]
        return started, sizes

    def test_each_job_starts_one_worker(self):
        """Workers took jobs only after they started, so a job started `size` of them."""
        started, _ = self.run_pool(['a'], size=20)

        self.assertEqual(started, ['a'])

    def test_the_pool_runs_every_job_with_at_most_size_workers(self):
        jobs = [f'job_{i}' for i in range(5)]

        started, sizes = self.run_pool(jobs, size=2)

        self.assertEqual(started, jobs)
        self.assertEqual(max(sizes), 2)


class JobsFinishedTests(TestCase):
    def setUp(self):
        self.queue = ProcessQueue(queue_config=QueueConfig.load(config=dict(concurrency=2)))
        self.queue.start()

    def test_a_completed_job_counts_once_it_is_cleaned_up(self):
        self.assertFalse(self.queue.jobs_finished())
        self.queue.job_dict['block_run_1'] = JobStatus.COMPLETED
        self.assertTrue(self.queue.jobs_finished())

        # Removed by clean_up_jobs, as at the end of a scheduler run: the next wait
        # still starts early, since that run may have missed it.
        self.queue.clean_up_jobs()
        self.assertNotIn('block_run_1', self.queue.job_dict)
        self.assertTrue(self.queue.jobs_finished())
        self.assertFalse(self.queue.jobs_finished())


seen_during_job = {}


def register_alias_and_record(queue_job_dict):
    import os

    from mage_ai.orchestration.queue import process_queue

    process_queue.register_job_alias('block_run_2')
    seen_during_job['alias'] = queue_job_dict.get('block_run_2')
    seen_during_job['pid'] = os.getpid()


class AliasRedis:
    def __init__(self):
        self.values = {}

    def get(self, key):
        return self.values.get(key)

    def set(self, key, value, **kwargs):
        self.values[key] = value

    def delete(self, key):
        self.values.pop(key, None)


class JobAliasTests(TestCase):
    def test_an_alias_points_at_the_running_job_until_it_ends(self):
        from mage_ai.orchestration.queue import process_queue

        job_dict = {'block_run_1': JobStatus.QUEUED}
        redis = AliasRedis()
        key = process_queue._redis_job_key('block_run_1')
        redis.set(key, 'client_a')
        worker = process_queue.Worker(
            ['block_run_1', register_alias_and_record, (job_dict,), {}],
            job_dict,
            client_id='client_a',
        )
        with patch.object(process_queue, 'init_redis_client', return_value=redis), \
                patch.object(process_queue, 'exit_with_parent'), \
                patch.object(process_queue, 'start_session_and_run',
                             side_effect=lambda target, *a, **k: target(*a, **k)):
            worker.redis_url = 'redis://fake'
            worker.run()

        # During the job the alias held this process's pid, in Redis too.
        self.assertEqual(seen_during_job['alias'], seen_during_job['pid'])
        # When the job ended, both were marked completed and their keys released.
        self.assertEqual(job_dict['block_run_1'], JobStatus.COMPLETED)
        self.assertEqual(job_dict['block_run_2'], JobStatus.COMPLETED)
        self.assertEqual(redis.values, {})

    def test_a_key_another_process_took_is_kept(self):
        from mage_ai.orchestration.queue import process_queue

        redis = AliasRedis()
        key = process_queue._redis_job_key('block_run_1')
        redis.set(key, 'client_b')

        process_queue._release_redis_job_key(redis, 'client_a', 'block_run_1')

        self.assertEqual(redis.get(key), 'client_b')

    def test_outside_a_worker_an_alias_does_nothing(self):
        from mage_ai.orchestration.queue import process_queue

        process_queue.register_job_alias('block_run_9')


class PolarsAfterForkTests(TestCase):
    def test_a_worker_runs_polars_after_its_scheduler_used_polars(self):
        """
        Linux forked the worker pool and its workers. A process forked after its parent ran
        Polars' thread pool has the pool's state without its threads, and its first Polars
        call waited forever: the Polars blocks of scheduled runs hung until their timeout.
        """
        warm_polars()
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, True)
        result = Path(directory, 'result')
        queue = ProcessQueue(queue_config=QueueConfig.load(config=dict(concurrency=2)))
        queue.start()
        self.addCleanup(queue.mp_manager.shutdown)
        self.addCleanup(queue.stop)

        queue.enqueue('polars_job', use_polars, str(result))
        wait_for(result, 120)

        self.assertTrue(result.exists(), 'The worker did not finish its Polars job.')
        self.assertEqual(result.read_text(), '7')


class SweepDeadJobKeysTest(unittest.TestCase):
    def test_job_keys_of_gone_replicas_are_deleted(self):
        """A replica killed while jobs ran left their keys in Redis (upstream #6102)."""
        import fnmatch

        from mage_ai.orchestration.queue.process_queue import sweep_dead_job_keys
        from mage_ai.services.redis.redis import redis_namespace

        ns = redis_namespace()

        class Redis(dict):
            def scan_iter(self, match, count):
                return [k for k in list(self) if fnmatch.fnmatch(k, match)]

            def delete(self, key):
                self.pop(key, None)

        redis = Redis({
            'alive': '1',
            f'{ns}:mine': 'me',
            f'{ns}:running': 'alive',
            f'{ns}:orphan': 'gone',
            f'{ns}:kill_job_1': '1',
        })

        self.assertEqual(sweep_dead_job_keys(redis, 'me'), 1)
        self.assertEqual(
            sorted(redis),
            sorted(['alive', f'{ns}:mine', f'{ns}:running', f'{ns}:kill_job_1']),
        )
