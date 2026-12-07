"""
Two or more schedulers on one PostgreSQL database run each trigger occurrence once (I-950,
SCHEDULER_RUST.md step C), with every lock off and the read check bypassed, so the claim's
unique key is the only arbiter: four processes create the same 50 occurrences at once.
"""
import subprocess
import sys
import textwrap

from sqlalchemy import create_engine, text

from integration_tests.postgres.test_migrations import _alembic, database  # noqa: F401

DATES = 50
PROCESSES = 4

SCHEDULER = textwrap.dedent('''
    import sys
    from datetime import datetime, timedelta, timezone
    from unittest.mock import patch

    from mage_ai.orchestration.db import db_connection
    from mage_ai.orchestration.db.models.schedules import PipelineRun

    db_connection.start_session()
    schedule_id = int(sys.argv[1])
    start = datetime(2026, 12, 1, tzinfo=timezone.utc)
    created = 0
    with patch.object(PipelineRun, 'query') as query:
        query.filter.return_value.first.return_value = None
        for i in range(int(sys.argv[2])):
            run = PipelineRun.create(
                create_block_runs=False,
                execution_date=start + timedelta(hours=i),
                pipeline_schedule_id=schedule_id,
                pipeline_uuid='p',
                prevent_duplicates=True,
            )
            created += run is not None
    db_connection.session.remove()
    print(created)
''')


def test_four_schedulers_create_each_occurrence_once(database, tmp_path):  # noqa: F811
    _alembic(database, 'upgrade', 'head')
    engine = create_engine(database)
    with engine.begin() as connection:
        schedule_id = connection.execute(text(
            'INSERT INTO pipeline_schedule (name, pipeline_uuid, schedule_type) '
            "VALUES ('hourly', 'p', 'TIME') RETURNING id"
        )).scalar()
    environment = dict(
        __import__('os').environ,
        MAGE_DATABASE_CONNECTION_URL=database,
        MAGE_REPO_PATH=str(tmp_path),
        # pytest's ENV=test_mage would point the schedulers at the unit tests' SQLite.
        ENV='',
    )
    processes = [
        subprocess.Popen(
            [sys.executable, '-c', SCHEDULER, str(schedule_id), str(DATES)],
            env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        for _ in range(PROCESSES)
    ]
    created = []
    for process in processes:
        out, err = process.communicate(timeout=300)
        assert process.returncode == 0, err[-3000:]
        created.append(int(out.strip().splitlines()[-1]))

    with engine.connect() as connection:
        runs = connection.execute(text(
            'SELECT execution_date, count(*) FROM pipeline_run '
            'WHERE pipeline_schedule_id = :id GROUP BY execution_date'
        ), dict(id=schedule_id)).all()
        claims = connection.execute(text(
            'SELECT count(*), count(pipeline_run_id) FROM pipeline_schedule_occurrence '
            'WHERE pipeline_schedule_id = :id'
        ), dict(id=schedule_id)).one()
    engine.dispose()
    assert sum(created) == DATES, created
    assert len(runs) == DATES
    assert all(count == 1 for _, count in runs), [r for r in runs if r[1] > 1]
    assert tuple(claims) == (DATES, DATES)
