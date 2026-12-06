"""Widen block_run.status where it is text

On PostgreSQL the status is an enum type, and UPSTREAM_FAILED and CONDITION_FAILED were added
to it (847ea6602d6f, dfe49d040487). Elsewhere it is text as wide as the longest status when the
table was made, 9 characters (COMPLETED): on SQL Server a block run that failed upstream or on
its condition could not be saved ("would be truncated").

Revision ID: f2a7c4d9b1e3
Revises: e5b9c3a1f6d8
Create Date: 2026-12-06

"""
import sqlalchemy as sa
from alembic import op

revision = 'f2a7c4d9b1e3'
down_revision = 'e5b9c3a1f6d8'
branch_labels = None
depends_on = None

# SQLite keeps any length; PostgreSQL has the enum type.
WIDENED = ('mssql', 'mysql', 'mariadb')


def upgrade() -> None:
    if op.get_bind().dialect.name not in WIDENED:
        return
    with op.batch_alter_table('block_run') as batch_op:
        batch_op.alter_column(
            'status',
            existing_type=sa.String(length=9),
            type_=sa.String(length=32),
            existing_nullable=True,
        )


def downgrade() -> None:
    if op.get_bind().dialect.name not in WIDENED:
        return
    with op.batch_alter_table('block_run') as batch_op:
        batch_op.alter_column(
            'status',
            existing_type=sa.String(length=32),
            type_=sa.String(length=9),
            existing_nullable=True,
        )
