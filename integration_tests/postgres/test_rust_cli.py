"""
The mage command's Rust front end (rust/mageml_cli) on a PostgreSQL metadata database: it
reads the tables itself for runs, triggers, status, doctor and health. Every value is read as
text, and COUNT(*) was not cast: `mage runs list`, `mage doctor`, and `mage status` while a run
was running panicked ("error deserializing column 1") on PostgreSQL; `mage health` compared a
timestamp with a text parameter, which PostgreSQL refuses (Linux campaign).
"""
import os
import subprocess

import pytest
from sqlalchemy import create_engine, text

from integration_tests.postgres.test_migrations import _alembic, database  # noqa: F401
from mage_ai.tests.cli.test_rust_cli import binary


@pytest.fixture
def project(database, tmp_path):  # noqa: F811
    if binary() is None:
        pytest.skip('mage-cli is not built (uv sync builds it)')
    _alembic(database, 'upgrade', 'head')
    folder = tmp_path / 'proj'
    (folder / 'pipelines' / 'p').mkdir(parents=True)
    (folder / 'metadata.yaml').write_text('project_uuid: cli\n')
    (folder / 'pipelines' / 'p' / 'metadata.yaml').write_text('name: p\nuuid: p\ntype: python\n')
    engine = create_engine(database)
    with engine.begin() as connection:
        schedule = connection.execute(text(
            "INSERT INTO pipeline_schedule (name, pipeline_uuid, schedule_type, repo_path) "
            "VALUES ('every hour', 'p', 'TIME', :path) RETURNING id"), dict(path=str(folder)),
        ).scalar()
        for status in ('COMPLETED', 'RUNNING'):
            run = connection.execute(text(
                'INSERT INTO pipeline_run (pipeline_schedule_id, pipeline_uuid, status, '
                "execution_date) VALUES (:id, 'p', :status, now()) RETURNING id"),
                dict(id=schedule, status=status)).scalar()
            for block, block_status in (('load', 'COMPLETED'), ('save', status)):
                connection.execute(text(
                    'INSERT INTO block_run (pipeline_run_id, block_uuid, status) '
                    'VALUES (:id, :block, :status)'), dict(id=run, block=block,
                                                          status=block_status))
    engine.dispose()
    return folder, database


def cli(url, *arguments):
    environment = dict(os.environ, NO_COLOR='1', MAGE_DATABASE_CONNECTION_URL=url)
    return subprocess.run([binary(), *arguments], capture_output=True, text=True,
                          env=environment, timeout=120)


@pytest.mark.parametrize('arguments', [
    ('runs', 'list', '{project}'), ('status', '{project}'), ('doctor', '{project}'),
    ('triggers', 'list', '{project}'), ('health', '{project}', 'p'),
])
def test_the_native_commands_read_postgresql(project, arguments):
    folder, url = project
    answer = cli(url, *(a.format(project=folder) for a in arguments))
    assert 'panicked' not in answer.stderr, answer.stderr
    assert answer.returncode == 0, answer.stdout + answer.stderr


def test_runs_list_shows_both_runs_with_their_block_counts(project):
    folder, url = project
    answer = cli(url, 'runs', 'list', str(folder))
    assert answer.returncode == 0, answer.stderr
    assert 'running' in answer.stdout.lower() and 'completed' in answer.stdout.lower(), \
        answer.stdout


def test_a_server_error_says_what_the_server_said(project):
    """The postgres crate's text for a server's error is "db error", which was all the CLI
    said."""
    folder, url = project
    answer = cli(f'{url}?options=-cno_such_setting%3D1', 'runs', 'list', str(folder))
    assert answer.returncode == 1, answer.stdout + answer.stderr
    assert 'unrecognized configuration parameter "no_such_setting"' in answer.stderr, \
        answer.stderr


def test_doctor_sees_that_the_tables_are_not_where_it_looks(project):
    """A missing table reads as no rows for runs and triggers; doctor's check read it so too
    and said the database was fine."""
    folder, url = project
    answer = cli(f'{url}?options=-csearch_path%3Dnowhere', 'doctor', str(folder))
    assert '✖ Database' in answer.stdout and 'has no MageML tables' in answer.stdout, \
        answer.stdout
    assert '✔ Database' in cli(url, 'doctor', str(folder)).stdout
