"""
Checks of MageML's database migrations on a database: every migration steps down and up again
from the head, and the schema at the head matches the models. Shared by the SQLite unit test
and the PostgreSQL and SQL Server integration tests.
"""
import os
from typing import List

# Known and accepted differences between the models and the migrated schema, by dialect.
ACCEPTED = {
    # The model says not null; the column was made nullable and has rows that may be null.
    ('*', 'modify_nullable', 'secret', 'name'),
    # SQL Server indexes no VARCHAR(max) column (42a14d6143f1).
    ('mssql', 'add_index', 'oauth2_access_token', 'ix_oauth2_access_token_token'),
    # Wider than the enum's longest name where it is text (f2a7c4d9b1e3).
    ('mssql', 'modify_type', 'block_run', 'status'),
    ('sqlite', 'modify_type', 'block_run', 'status'),
    ('sqlite', 'modify_type', 'pipeline_schedule', 'schedule_type'),
}


def alembic_config(url: str):
    from alembic.config import Config

    import mage_ai.orchestration.db.database_manager as database_manager

    folder = os.path.dirname(database_manager.__file__)
    config = Config(os.path.join(folder, 'alembic.ini'), attributes={'configure_logger': False})
    config.set_main_option('script_location', os.path.join(folder, 'migrations'))
    config.set_main_option('sqlalchemy.url', url.replace('%', '%%'))
    return config


def revisions(config) -> List[str]:
    """Revisions from the head down to the first."""
    from alembic.script import ScriptDirectory

    return [r.revision for r in ScriptDirectory.from_config(config).walk_revisions()]


def step_every_migration(config) -> None:
    """From the head, each migration down, up and down again, to the first: a downgrade that
    leaves something behind fails the upgrade after it. Ends at the first revision."""
    from alembic import command

    command.upgrade(config, 'head')
    found = revisions(config)
    for revision, below in zip(found, found[1:]):
        try:
            command.downgrade(config, below)
            command.upgrade(config, revision)
            command.downgrade(config, below)
        except Exception as error:
            raise AssertionError(f'migration {revision} does not step down and up: {error}')


def differences_at_head(url: str) -> List[str]:
    """What the models have that the migrated schema does not, or the other way, less the
    accepted differences."""
    from alembic import command
    from alembic.autogenerate import compare_metadata
    from alembic.migration import MigrationContext
    from sqlalchemy import create_engine

    import mage_ai.orchestration.db.models.audit_events  # noqa: F401
    import mage_ai.orchestration.db.models.oauth  # noqa: F401
    import mage_ai.orchestration.db.models.projects  # noqa: F401
    import mage_ai.orchestration.db.models.schedules  # noqa: F401
    import mage_ai.orchestration.db.models.secrets  # noqa: F401
    import mage_ai.orchestration.db.models.tags  # noqa: F401
    from mage_ai.orchestration.db.models.base import Base

    command.upgrade(alembic_config(url), 'head')
    engine = create_engine(url)
    try:
        with engine.connect() as connection:
            dialect = connection.dialect.name
            found = compare_metadata(MigrationContext.configure(connection), Base.metadata)
    finally:
        engine.dispose()

    def key(difference):
        if isinstance(difference, list):
            difference = difference[0]
        kind = difference[0]
        if kind in ('add_index', 'remove_index'):
            index = difference[1]
            return kind, index.table.name, index.name
        if kind in ('add_table', 'remove_table'):
            return kind, difference[1].name, None
        if kind in ('modify_type', 'modify_nullable', 'modify_default'):
            return kind, difference[2], difference[3]
        return kind, str(difference), None

    left = []
    for difference in found:
        kind, table, name = key(difference)
        if ('*', kind, table, name) in ACCEPTED or (dialect, kind, table, name) in ACCEPTED:
            continue
        left.append(f'{kind} {table} {name}')
    return left


def save_long_statuses(url: str) -> None:
    """A block run that failed on its condition and an after-run trigger are saved and read."""
    from sqlalchemy import create_engine, text

    engine = create_engine(url)
    try:
        with engine.begin() as connection:
            connection.execute(text(
                "INSERT INTO pipeline_schedule (name, pipeline_uuid, schedule_type, status) "
                "VALUES ('after', 'p', 'AFTER_RUN', 'INACTIVE')"
            ))
            connection.execute(text(
                "INSERT INTO pipeline_run (pipeline_uuid, status) VALUES ('p', 'COMPLETED')"
            ))
            run_id = connection.execute(text('SELECT max(id) FROM pipeline_run')).scalar()
            for status in ('UPSTREAM_FAILED', 'CONDITION_FAILED'):
                connection.execute(text(
                    'INSERT INTO block_run (pipeline_run_id, block_uuid, status, attempt) '
                    f"VALUES ({run_id}, 'b', '{status}', 0)"
                ))
        with engine.connect() as connection:
            statuses = connection.execute(text('SELECT status FROM block_run')).scalars().all()
        assert sorted(statuses) == ['CONDITION_FAILED', 'UPSTREAM_FAILED'], statuses
    finally:
        engine.dispose()


# The head revision of each release, for upgrade checks: a database a release made, with its
# rows, migrates to today's head.
RELEASE_HEADS = {
    # 0.1.1 and 0.2.0 kept 0.1.0's schema, 0.4.0 kept 0.3.0's and 0.5.1 kept 0.5.0's.
    '0.1.0': 'b4e8d2f61c09',
    '0.3.0': 'c6f1a9e4d2b7',
    '0.5.0': 'd2a7f4c8e913',
    '0.6.0': 'e5b9c3a1f6d8',
    '0.7.0': 'f2a7c4d9b1e3',
    '0.8.0': 'f880c4624026',
    # 0.9.5 kept 0.8.0's schema; listed as the last release before 41bd447afeb3 (L-238).
    '0.9.5': 'f880c4624026',
    '0.9.6': '6cfa697ff217',
    '0.9.7': 'b7e4c2a91d35',
}


def upgrade_with_rows(url: str, from_revision: str) -> None:
    """A database at from_revision, with a user, a trigger, a run and its block run, upgrades
    to the head with every row as it was."""
    from alembic import command
    from sqlalchemy import create_engine, text

    config = alembic_config(url)
    command.upgrade(config, from_revision)
    engine = create_engine(url)
    rows = {
        'user': "SELECT username, email FROM \"user\"",
        'pipeline_schedule': 'SELECT name, pipeline_uuid, schedule_type, status '
                             'FROM pipeline_schedule',
        'pipeline_run': 'SELECT pipeline_uuid, status, metrics FROM pipeline_run',
        'block_run': 'SELECT block_uuid, status FROM block_run',
    }
    try:
        with engine.begin() as connection:
            connection.execute(text(
                "INSERT INTO \"user\" (username, email, password_hash) "
                "VALUES ('kept', 'kept@example.com', 'x')"
            ))
            connection.execute(text(
                "INSERT INTO pipeline_schedule (name, pipeline_uuid, schedule_type, status) "
                "VALUES ('daily', 'orders', 'TIME', 'ACTIVE')"
            ))
            connection.execute(text(
                "INSERT INTO pipeline_run (pipeline_uuid, status, metrics) "
                "VALUES ('orders', 'FAILED', '{\"error\": {\"message\": \"did not start\"}}')"
            ))
            run_id = connection.execute(text('SELECT max(id) FROM pipeline_run')).scalar()
            connection.execute(text(
                'INSERT INTO block_run (pipeline_run_id, block_uuid, status) '
                f"VALUES ({run_id}, 'load', 'COMPLETED')"
            ))
        with engine.connect() as connection:
            before = {name: [tuple(r) for r in connection.execute(text(query))]
                      for name, query in rows.items()}
        engine.dispose()

        command.upgrade(config, 'head')
        with engine.connect() as connection:
            after = {name: [tuple(r) for r in connection.execute(text(query))]
                     for name, query in rows.items()}
        assert after == before, (before, after)
    finally:
        engine.dispose()
