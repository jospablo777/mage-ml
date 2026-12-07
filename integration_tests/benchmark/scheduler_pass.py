"""
Times one scheduler pass that has to start many runs at once (SCHEDULER_RUST.md step D):
a new project with N pipelines of five blocks, each with an hourly trigger that is due,
then schedule_all() once. Jobs are not executed: the job manager's enqueue is a stub, so
the time is the scheduler's own (deciding, claiming, creating runs and block runs, starting
them, queueing their first blocks).

    uv run python -m integration_tests.benchmark.scheduler_pass --pipelines 200 [--profile]

Prints the pass time and the database statements it sent; --profile adds the top of a
cProfile by cumulative time. SQLite in the project's data folder, as `mage start` uses.
"""
import argparse
import os
import sys
import tempfile
import time


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--pipelines', type=int, default=200)
    parser.add_argument('--profile', action='store_true')
    parser.add_argument('--top', type=int, default=40)
    parser.add_argument('--callees', default=None, help='a function name to list the callees of')
    args = parser.parse_args()

    folder = tempfile.mkdtemp(prefix='scheduler_pass_')
    project = os.path.join(folder, 'project')
    os.environ['MAGE_REPO_PATH'] = project
    # A database of its own: started from the repository's root, Mage would otherwise use
    # the checkout's development database (mage_ai/orchestration/db/mage-ai.db).
    os.environ['MAGE_DATABASE_CONNECTION_URL'] = f"sqlite:///{os.path.join(folder, 'mage.db')}"
    # And a data folder of its own: the default, ~/.mage_data/project, is shared by every
    # project named "project".
    os.environ['MAGE_DATA_DIR'] = os.path.join(folder, 'data')
    os.environ.pop('ENV', None)
    os.environ['MAGE_JOB_ENGINE'] = 'off'

    from mage_ai.data_preparation.repo_manager import init_repo, set_repo_path

    init_repo(project)
    set_repo_path(project)

    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.pipeline import Pipeline
    from mage_ai.data_preparation.models.triggers import ScheduleStatus, ScheduleType
    from mage_ai.orchestration.db import db_connection
    from mage_ai.orchestration.db.database_manager import database_manager
    from mage_ai.orchestration.db.models.schedules import (
        BlockRun,
        PipelineRun,
        PipelineSchedule,
    )

    database_manager.run_migrations()
    db_connection.start_session()

    started = time.perf_counter()
    for i in range(args.pipelines):
        pipeline = Pipeline.create(f'p{i:04d}', repo_path=project)
        previous = []
        for j, kind in enumerate(
            ('data_loader', 'transformer', 'transformer', 'transformer', 'data_exporter'),
        ):
            block = Block.create(f'p{i:04d}_b{j}', kind, project, language='python')
            pipeline.add_block(block, upstream_block_uuids=previous)
            previous = [block.uuid]
        PipelineSchedule.create(
            name=f't{i:04d}',
            pipeline_uuid=pipeline.uuid,
            schedule_type=ScheduleType.TIME,
            schedule_interval='@hourly',
            start_time=__import__('datetime').datetime(2026, 1, 1),
            status=ScheduleStatus.ACTIVE,
        )
    print(f'project of {args.pipelines} pipelines made in {time.perf_counter() - started:.1f} s',
          flush=True)

    import mage_ai.orchestration.job_manager as jobs

    class StubJobs:
        enqueued = 0

        def __getattr__(self, name):
            return lambda *a, **k: False

        def add_job(self, *a, **k):
            StubJobs.enqueued += 1

        def has_pipeline_run_job(self, *a, **k):
            return False

        def has_block_run_job(self, *a, **k):
            return False

        def has_integration_stream_job(self, *a, **k):
            return False

    jobs.job_manager = StubJobs()

    from sqlalchemy import event

    statements = [0]
    engine = db_connection.session.get_bind()

    @event.listens_for(engine, 'before_cursor_execute')
    def count(*_):
        statements[0] += 1

    from mage_ai.orchestration.pipeline_scheduler import schedule_all

    profiler = None
    if args.profile:
        import cProfile

        profiler = cProfile.Profile()
        profiler.enable()
    started = time.perf_counter()
    schedule_all()
    seconds = time.perf_counter() - started
    if profiler:
        profiler.disable()

    db_connection.session.expire_all()
    runs = PipelineRun.query.count()
    block_runs = BlockRun.query.count()
    print(f'pass: {seconds:.2f} s, {statements[0]} statements, {runs} runs, '
          f'{block_runs} block runs, {StubJobs.enqueued} jobs queued', flush=True)
    if profiler:
        import pstats

        pstats.Stats(profiler, stream=sys.stdout).strip_dirs().sort_stats('cumulative').print_stats(
            args.top,
        )
        if args.callees:
            pstats.Stats(profiler, stream=sys.stdout).strip_dirs().sort_stats(
                'cumulative',
            ).print_callees(args.callees)


if __name__ == '__main__':
    main()
