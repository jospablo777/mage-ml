"""Times with microseconds on MySQL and MariaDB

DateTime was DATETIME there, which keeps whole seconds: a run's started_at of
13:21:16.219427 was stored as 13:21:16 (L-238). Each time column of MageML's tables becomes
DATETIME(6), with its nullability, default and ON UPDATE kept; a new database gets there
through this migration too, and the models declare it (models/base.py Time). Times written
before keep their whole seconds. MariaDB copies each table once, for all its columns. Other
databases: no change.

Revision ID: 41bd447afeb3
Revises: f880c4624026
Create Date: 2026-12-19

"""
from collections import defaultdict

import sqlalchemy as sa
from alembic import op

revision = '41bd447afeb3'
down_revision = 'f880c4624026'
branch_labels = None
depends_on = None

TABLES = (
    'audit_event', 'backfill', 'block_run', 'event_matcher', 'generic_job',
    'oauth2_access_token', 'oauth2_application', 'permission', 'pipeline_run',
    'pipeline_schedule', 'pipeline_schedule_occurrence', 'role', 'role_permission',
    'scheduler_lease', 'secret', 'tag', 'tag_association', 'user', 'user_project',
    'user_role',
)


def _now(precision: int) -> str:
    return f'CURRENT_TIMESTAMP({precision})' if precision else 'CURRENT_TIMESTAMP'


def _set_precision(precision: int) -> None:
    bind = op.get_bind()
    if bind.dialect.name not in ('mysql', 'mariadb'):
        return
    rows = bind.execute(sa.text(
        'SELECT TABLE_NAME, COLUMN_NAME, IS_NULLABLE, COLUMN_DEFAULT, EXTRA '
        'FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() '
        "AND DATA_TYPE = 'datetime' AND DATETIME_PRECISION <> :precision "
        'ORDER BY TABLE_NAME, ORDINAL_POSITION'), dict(precision=precision)).all()
    changes = defaultdict(list)
    for table, column, nullable, default, extra in rows:
        if table not in TABLES:
            continue
        clause = f'MODIFY `{column}` DATETIME({precision}) '
        clause += 'NULL' if nullable == 'YES' else 'NOT NULL'
        if default and default.upper() != 'NULL':
            if default.lower().startswith(('current_timestamp', 'now(')):
                clause += f' DEFAULT {_now(precision)}'
            elif default.startswith("'"):
                clause += f' DEFAULT {default}'
            else:
                # MariaDB gives a literal default quoted; MySQL does not.
                quoted = default.replace("'", "''")
                clause += f" DEFAULT '{quoted}'"
        if 'on update' in (extra or '').lower():
            clause += f' ON UPDATE {_now(precision)}'
        changes[table].append(clause)
    for table, clauses in changes.items():
        op.execute(f'ALTER TABLE `{table}` {", ".join(clauses)}')


def upgrade() -> None:
    _set_precision(6)


def downgrade() -> None:
    # Rounds each time to the second, as the columns kept them before.
    _set_precision(0)
