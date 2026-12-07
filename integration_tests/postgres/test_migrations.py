"""
MageML's database migrations on PostgreSQL, which enforces foreign keys: upgrade and
downgrade with rows in the tables they touch.
"""
import os
import uuid

import pytest
from sqlalchemy import create_engine, text

AFTER_RUN = 'b4e8d2f61c09'
BEFORE_AFTER_RUN = 'a7c31e9f0d42'


def _alembic(url, action, revision):
    from alembic import command
    from alembic.config import Config

    import mage_ai.orchestration.db.database_manager as database_manager

    folder = os.path.dirname(database_manager.__file__)
    config = Config(os.path.join(folder, 'alembic.ini'), attributes={'configure_logger': False})
    config.set_main_option('script_location', os.path.join(folder, 'migrations'))
    config.set_main_option('sqlalchemy.url', url.replace('%', '%%'))
    getattr(command, action)(config, revision)


@pytest.fixture
def database(postgres_settings):
    s = postgres_settings
    server = f"postgresql://{s['user']}:{s['password']}@{s['host']}:{s['port']}"
    name = f'mage_migrations_{uuid.uuid4().hex[:8]}'
    admin = create_engine(f'{server}/postgres', isolation_level='AUTOCOMMIT')
    with admin.connect() as connection:
        connection.execute(text(f'CREATE DATABASE {name}'))
    yield f'{server}/{name}'
    with admin.connect() as connection:
        connection.execute(text(f'DROP DATABASE IF EXISTS {name} WITH (FORCE)'))
    admin.dispose()


def _trigger_with_a_run(connection, schedule_type):
    schedule = connection.execute(text(
        'INSERT INTO pipeline_schedule (name, pipeline_uuid, schedule_type) '
        "VALUES (:name, 'p', :type) RETURNING id"
    ), dict(name=f'trigger_{schedule_type.lower()}', type=schedule_type)).scalar()
    run = connection.execute(text(
        "INSERT INTO pipeline_run (pipeline_schedule_id, pipeline_uuid) VALUES (:id, 'p') "
        'RETURNING id'
    ), dict(id=schedule)).scalar()
    connection.execute(text(
        "INSERT INTO block_run (pipeline_run_id, block_uuid) VALUES (:id, 'load')"
    ), dict(id=run))


def test_the_after_run_migration_downgrades_with_runs_of_after_run_triggers(database):
    """
    The downgrade deleted the after_run triggers while pipeline runs still referenced them,
    and PostgreSQL refused it: a database with one after-run run could not downgrade.
    """
    _alembic(database, 'upgrade', 'head')
    engine = create_engine(database)
    with engine.begin() as connection:
        _trigger_with_a_run(connection, 'AFTER_RUN')
        _trigger_with_a_run(connection, 'TIME')

    _alembic(database, 'downgrade', BEFORE_AFTER_RUN)

    with engine.connect() as connection:
        types = connection.execute(text('SELECT unnest(enum_range(NULL::scheduletype))'))
        assert [row[0] for row in types] == ['TIME', 'API', 'EVENT']
        schedules = connection.execute(text('SELECT schedule_type FROM pipeline_schedule'))
        assert [row[0] for row in schedules] == ['TIME']
        assert connection.execute(text('SELECT count(*) FROM pipeline_run')).scalar() == 1
        assert connection.execute(text('SELECT count(*) FROM block_run')).scalar() == 1

    _alembic(database, 'upgrade', AFTER_RUN)
    with engine.connect() as connection:
        types = connection.execute(text('SELECT unnest(enum_range(NULL::scheduletype))'))
        assert 'AFTER_RUN' in [row[0] for row in types]
    engine.dispose()


def test_the_audit_log_table_upgrades_and_downgrades(database):
    _alembic(database, 'upgrade', 'head')
    engine = create_engine(database)
    with engine.begin() as connection:
        connection.execute(text(
            'INSERT INTO audit_event (user_name, action, object_type, outcome, changes, count) '
            "VALUES ('owner@example.com', 'update', 'blocks', 'succeeded', '{\"rows\": 3}', 2)"
        ))
        row = connection.execute(text(
            'SELECT user_name, changes, count, created_at IS NOT NULL FROM audit_event',
        )).one()
    assert tuple(row) == ('owner@example.com', {'rows': 3}, 2, True)

    _alembic(database, 'downgrade', AFTER_RUN)
    with engine.connect() as connection:
        assert connection.execute(text("SELECT to_regclass('audit_event')")).scalar() is None
    _alembic(database, 'upgrade', 'head')


def test_every_migration_steps_down_and_up(database):
    """A downgrade that left its enum types behind failed the next upgrade (I-903)."""
    from mage_ai.tests.orchestration.db.migration_fixtures import (
        alembic_config,
        step_every_migration,
    )

    step_every_migration(alembic_config(database))


def test_the_schema_at_the_head_matches_the_models(database):
    from mage_ai.tests.orchestration.db.migration_fixtures import (
        differences_at_head,
        save_long_statuses,
    )

    assert differences_at_head(database) == []
    save_long_statuses(database)


def test_a_schema_named_in_the_search_path_holds_every_table(database):
    """As the production settings page shows: ?options=-c search_path=<schema>."""
    from mage_ai.tests.orchestration.db.migration_fixtures import (
        differences_at_head,
        save_long_statuses,
    )

    engine = create_engine(database, isolation_level='AUTOCOMMIT')
    with engine.connect() as connection:
        connection.execute(text('CREATE SCHEMA mage_app'))
    url = database.replace('postgresql://', 'postgresql+psycopg2://', 1) + \
        '?options=-c%20search_path%3Dmage_app'
    assert differences_at_head(url) == []
    save_long_statuses(url)
    with engine.connect() as connection:
        schemas = dict(connection.execute(text(
            "SELECT table_schema, count(*) FROM information_schema.tables "
            "WHERE table_schema IN ('public', 'mage_app') GROUP BY 1"
        )).all())
    engine.dispose()
    assert schemas.get('public') is None, schemas
    assert schemas['mage_app'] >= 20, schemas


def _release_heads():
    from mage_ai.tests.orchestration.db.migration_fixtures import RELEASE_HEADS

    return RELEASE_HEADS


@pytest.mark.parametrize('release', sorted(_release_heads()))
def test_a_database_of_each_release_upgrades_with_its_rows(database, release):
    """A user upgrading from a release keeps users, triggers and runs, on PostgreSQL's enum
    types and foreign keys too; the schema at the head then matches the models. A database
    of its own per release, as a user has: one shared by the releases got the second
    release's rows on top of the first's (a duplicate user, I-951)."""
    from mage_ai.tests.orchestration.db.migration_fixtures import (
        differences_at_head,
        upgrade_with_rows,
    )

    upgrade_with_rows(database, _release_heads()[release])
    assert differences_at_head(database) == []
