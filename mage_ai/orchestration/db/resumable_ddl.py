"""
Upgrades of a MariaDB or MySQL metadata database that resume where a stopped one left off.

MariaDB commits each schema change as it runs, and Alembic stamps a revision after its
statements. A start killed in between (Ctrl+C, the OOM killer, a container stop) left a
column added under the old revision, and every later start failed with "Duplicate column
name" (L-292; SQLite had the same failure, L-051, and runs its upgrade in one transaction
now). On these databases each schema change of an upgrade first looks at the schema: a
column, table, index or constraint that is already there is not added again, one already
gone is not dropped again, and a column already renamed is not renamed again. The
statements of a migration that ran before the stop are skipped and the rest run.

Data statements (op.execute) run as written: MageML's migrations write them so that they
can run twice.
"""
import logging
from typing import Optional

import sqlalchemy

logger = logging.getLogger(__name__)


def _inspector(connection):
    # A new inspector each time: the schema changes between statements.
    return sqlalchemy.inspect(connection)


def _has_table(connection, table: str, schema: Optional[str]) -> bool:
    return _inspector(connection).has_table(table, schema=schema)


def _columns(connection, table: str, schema: Optional[str]) -> set:
    if not _has_table(connection, table, schema):
        return set()
    return {column['name'] for column in _inspector(connection).get_columns(table, schema=schema)}


def _index_names(connection, table: str, schema: Optional[str]) -> set:
    if not _has_table(connection, table, schema):
        return set()
    inspector = _inspector(connection)
    names = {index['name'] for index in inspector.get_indexes(table, schema=schema)}
    names |= {c['name'] for c in inspector.get_unique_constraints(table, schema=schema)}
    return {name for name in names if name}


def _constraint_names(connection, table: str, schema: Optional[str]) -> set:
    if not _has_table(connection, table, schema):
        return set()
    inspector = _inspector(connection)
    names = _index_names(connection, table, schema)
    names |= {fk['name'] for fk in inspector.get_foreign_keys(table, schema=schema)}
    try:
        names |= {c['name'] for c in inspector.get_check_constraints(table, schema=schema)}
    except NotImplementedError:
        pass
    return {name for name in names if name}


def _skipped(what: str) -> None:
    logger.warning('Resuming an upgrade stopped before: %s is already done, skipped.', what)


def make_resumable(impl, connection) -> None:
    """Wraps the schema changes of this Alembic impl (one upgrade) to skip what is done."""
    add_column = impl.add_column
    drop_column = impl.drop_column
    create_table = impl.create_table
    drop_table = impl.drop_table
    create_index = impl.create_index
    drop_index = impl.drop_index
    add_constraint = impl.add_constraint
    drop_constraint = impl.drop_constraint
    alter_column = impl.alter_column

    def resumable_add_column(table_name, column, *, schema=None, **kw):
        if column.name in _columns(connection, table_name, schema):
            return _skipped(f'column {table_name}.{column.name}')
        return add_column(table_name, column, schema=schema, **kw)

    def resumable_drop_column(table_name, column, *, schema=None, **kw):
        name = getattr(column, 'name', column)
        if _has_table(connection, table_name, schema) and \
                name not in _columns(connection, table_name, schema):
            return _skipped(f'dropping column {table_name}.{name}')
        return drop_column(table_name, column, schema=schema, **kw)

    def resumable_create_table(table, **kw):
        if _has_table(connection, table.name, table.schema):
            return _skipped(f'table {table.name}')
        return create_table(table, **kw)

    def resumable_drop_table(table, **kw):
        if not _has_table(connection, table.name, table.schema):
            return _skipped(f'dropping table {table.name}')
        return drop_table(table, **kw)

    def resumable_create_index(index, **kw):
        table = index.table
        if index.name and index.name in _index_names(connection, table.name, table.schema):
            return _skipped(f'index {index.name}')
        return create_index(index, **kw)

    def resumable_drop_index(index, **kw):
        table = index.table
        if table is not None and index.name and \
                _has_table(connection, table.name, table.schema) and \
                index.name not in _index_names(connection, table.name, table.schema):
            return _skipped(f'dropping index {index.name}')
        return drop_index(index, **kw)

    def resumable_add_constraint(const, **kw):
        table = getattr(const, 'table', None)
        if table is not None and const.name and \
                const.name in _constraint_names(connection, table.name, table.schema):
            return _skipped(f'constraint {const.name}')
        return add_constraint(const, **kw)

    def resumable_drop_constraint(const, **kw):
        table = getattr(const, 'table', None)
        if table is not None and const.name and \
                _has_table(connection, table.name, table.schema) and \
                const.name not in _constraint_names(connection, table.name, table.schema):
            return _skipped(f'dropping constraint {const.name}')
        return drop_constraint(const, **kw)

    def resumable_alter_column(table_name, column_name, *, name=None, schema=None, **kw):
        if name and name != column_name:
            columns = _columns(connection, table_name, schema)
            if column_name not in columns and name in columns:
                # Renamed before the stop; the rest of the change runs on the new name.
                column_name, name = name, None
        return alter_column(table_name, column_name, name=name, schema=schema, **kw)

    impl.add_column = resumable_add_column
    impl.drop_column = resumable_drop_column
    impl.create_table = resumable_create_table
    impl.drop_table = resumable_drop_table
    impl.create_index = resumable_create_index
    impl.drop_index = resumable_drop_index
    impl.add_constraint = resumable_add_constraint
    impl.drop_constraint = resumable_drop_constraint
    impl.alter_column = resumable_alter_column
