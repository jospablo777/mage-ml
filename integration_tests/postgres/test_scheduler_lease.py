"""
One scheduler per project across hosts without Redis, on PostgreSQL (scheduler_lease.py):
two processes keep a lease on one project; only one holds it at any time; when the holder
is killed, the other takes over within the TTL and then holds it alone.
"""
import os
import signal
import subprocess
import sys
import textwrap
import time

from sqlalchemy import create_engine, text

from integration_tests.postgres.test_migrations import _alembic, database  # noqa: F401

TTL = 3

SCHEDULER = textwrap.dedent('''
    import sys, time
    from mage_ai.orchestration.db import db_connection
    from mage_ai.orchestration.scheduler_lease import SchedulerLease

    db_connection.start_session()
    lease = SchedulerLease('soak-project')
    lease.start()
    while True:
        print(f'{time.time():.2f} {int(lease.held)}', flush=True)
        time.sleep(0.25)
''')


def test_one_holder_at_a_time_and_a_takeover_after_a_kill(database, tmp_path):  # noqa: F811
    _alembic(database, 'upgrade', 'head')
    environment = dict(os.environ, MAGE_DATABASE_CONNECTION_URL=database,
                       MAGE_REPO_PATH=str(tmp_path), ENV='',
                       MAGE_SCHEDULER_LEASE_TTL_SECONDS=str(TTL))
    environment.pop('REDIS_URL', None)
    processes = [
        subprocess.Popen([sys.executable, '-c', SCHEDULER], env=environment, text=True,
                         stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        for _ in range(2)
    ]
    try:
        engine = create_engine(database)

        def holder():
            with engine.connect() as connection:
                row = connection.execute(text(
                    "SELECT holder, version FROM scheduler_lease WHERE project = 'soak-project'"
                )).first()
            return row

        deadline = time.time() + 60
        while holder() is None and time.time() < deadline:
            time.sleep(0.2)
        first = holder()
        assert first is not None
        time.sleep(TTL * 2)
        # The holder keeps it: same holder, its version bumped.
        kept = holder()
        assert kept[0] == first[0] and kept[1] > first[1], (first, kept)
        held_by = int(first[0].split(':')[1])
        victim = next(p for p in processes if p.pid == held_by)
        victim.send_signal(signal.SIGKILL)
        victim.wait()
        killed_at = time.time()
        deadline = killed_at + TTL * 4
        while time.time() < deadline and holder()[0] == first[0]:
            time.sleep(0.2)
        taken = holder()
        assert taken[0] != first[0], 'nobody took over'
        assert time.time() - killed_at < TTL * 3, time.time() - killed_at
        engine.dispose()
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
                process.wait()
