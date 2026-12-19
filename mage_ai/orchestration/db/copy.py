"""
Copies MageML's metadata database into another, for a project that outgrows SQLite (I-1089):
`mage db copy <project> --to <url>`.

The target is migrated to the head revision, then every table is copied in foreign key order
in one transaction on the target, with its ids; the secrets go as they are (they stay
readable: the key is the data folder's, which does not change). PostgreSQL's sequences are
set past the copied ids, and SQL Server takes the ids through IDENTITY_INSERT. Row counts
are compared per table at the end. The target must be empty: a copy never merges.
"""
import json
import logging
import os
from typing import Callable, Dict

from sqlalchemy import JSON, MetaData, create_engine, func, select, text

BATCH_ROWS = 5000
SKIPPED_TABLES = {'alembic_version'}


class CopyError(RuntimeError):
    pass


def migrate(url: str) -> None:
    """Upgrades the database at url to the head revision, as a server's start does."""
    from alembic import command
    from alembic.config import Config

    folder = os.path.dirname(os.path.abspath(__file__))
    config = Config(os.path.join(folder, 'alembic.ini'),
                    attributes={'configure_logger': False})
    config.set_main_option('script_location', os.path.join(folder, 'migrations'))
    config.set_main_option('sqlalchemy.url', url.replace('%', '%%'))
    logging.getLogger('alembic.runtime.migration').setLevel(logging.WARNING)
    command.upgrade(config, 'head')


def _engine(url: str, option: str):
    """The engine for url; a CopyError naming the extra when its driver is not installed."""
    from mage_ai.orchestration.db import (
        UnsupportedMetadataDatabase,
        connect_args_for,
        missing_driver_message,
        refuse_mysql_server,
    )

    try:
        # The server's connection arguments: PostgreSQL sessions in UTC, as MageML writes
        # and reads its times (L-235).
        engine = create_engine(url, connect_args=connect_args_for(url))
    except ModuleNotFoundError as error:
        raise CopyError(missing_driver_message(url, error.name or str(error), option)) from error
    # A MySQL server is refused before anything is read or migrated (L-236).
    refuse_mysql_server(engine, option)
    try:
        engine.connect().close()
    except UnsupportedMetadataDatabase as error:
        raise CopyError(str(error)) from error
    return engine


def _revision(engine) -> str:
    with engine.connect() as connection:
        return connection.execute(text('SELECT version_num FROM alembic_version')).scalar()


def _counts(engine, tables) -> Dict[str, int]:
    with engine.connect() as connection:
        return {t.name: connection.execute(select(func.count()).select_from(t)).scalar()
                for t in tables}


def copy_database(source_url: str, target_url: str,
                  say: Callable[[str], None] = print) -> Dict[str, int]:
    """Copies every table of source into target; returns the rows copied per table."""
    if source_url == target_url:
        raise CopyError('The source and the target are the same database.')
    source = _engine(source_url, '--from')
    target = _engine(target_url, '--to')
    say('Migrating the target to the current schema...')
    migrate(target_url)
    source_revision, target_revision = _revision(source), _revision(target)
    if source_revision != target_revision:
        raise CopyError(
            f'The source database is at revision {source_revision} and this MageML at '
            f'{target_revision}: start the server once on the source (it migrates), then copy.')

    source_meta, target_meta = MetaData(), MetaData()
    source_meta.reflect(source)
    target_meta.reflect(target)
    tables = [t for t in target_meta.sorted_tables
              if t.name not in SKIPPED_TABLES and t.name in source_meta.tables]
    occupied = {name: n for name, n in _counts(target, tables).items() if n}
    if occupied:
        raise CopyError(
            'The target database has rows already (' +
            ', '.join(f'{name}: {n}' for name, n in sorted(occupied.items())) +
            '). A copy never merges: give an empty database.')

    dialect = target.dialect.name
    copied = {}
    with source.connect() as reading, target.begin() as writing:
        for table in tables:
            source_table = source_meta.tables[table.name]
            columns = [c.name for c in table.columns if c.name in source_table.columns]
            identity = dialect == 'mssql' and any(
                getattr(c, 'identity', None) is not None or c.autoincrement is True
                for c in table.columns if c.name in columns)
            # A JSON column of one database can be text in another (SQL Server reflects
            # NVARCHAR): there the source's dicts and lists go as JSON text.
            as_text = {c.name for c in table.columns
                       if c.name in columns and not isinstance(c.type, JSON)}
            if identity:
                writing.execute(text(f'SET IDENTITY_INSERT {_quoted(writing, table)} ON'))
            rows = reading.execution_options(stream_results=True).execute(
                select(*[source_table.c[name] for name in columns]))
            count = 0
            while True:
                batch = rows.fetchmany(BATCH_ROWS)
                if not batch:
                    break
                writing.execute(table.insert(), [
                    {name: _text(value) if name in as_text else value
                     for name, value in zip(columns, row)}
                    for row in batch
                ])
                count += len(batch)
            if identity:
                writing.execute(text(f'SET IDENTITY_INSERT {_quoted(writing, table)} OFF'))
            copied[table.name] = count
            say(f'  {table.name}: {count} rows')
        if dialect == 'postgresql':
            for table in tables:
                _set_sequences(writing, table)

    source_counts, target_counts = _counts(source, tables), _counts(target, tables)
    different = {name: (source_counts[name], target_counts[name])
                 for name in source_counts if source_counts[name] != target_counts[name]}
    if different:
        raise CopyError('Row counts differ after the copy (source, target): ' + ', '.join(
            f'{name} {a}, {b}' for name, (a, b) in sorted(different.items())))
    return copied


def _text(value):
    return json.dumps(value) if isinstance(value, (dict, list)) else value


def _quoted(connection, table) -> str:
    return connection.dialect.identifier_preparer.format_table(table)


def _set_sequences(connection, table) -> None:
    """Sets each serial column's sequence past its largest copied value: inserts gave ids
    from 1 again and failed on the copied rows."""
    for column in table.columns:
        if not column.primary_key:
            continue
        sequence = connection.execute(text('SELECT pg_get_serial_sequence(:t, :c)'),
                                      dict(t=table.name, c=column.name)).scalar()
        if sequence:
            name = connection.dialect.identifier_preparer.quote(column.name)
            connection.execute(
                text(f'SELECT setval(:s, COALESCE((SELECT MAX({name}) FROM '
                     f'{_quoted(connection, table)}), 0) + 1, false)'),
                dict(s=sequence))
