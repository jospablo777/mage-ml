"""Add attempt to block_run

Each claim of a block run by a worker increments its attempt; the worker's status writes
apply only while the attempt is still its own, so a superseded worker cannot overwrite
a newer state.

Revision ID: a7c31e9f0d42
Revises: 39d36f1dab73
Create Date: 2026-10-10 13:00:00.000000

"""
from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision = 'a7c31e9f0d42'
down_revision = '39d36f1dab73'
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        'block_run',
        sa.Column('attempt', sa.Integer(), nullable=False, server_default='0'),
    )


def downgrade() -> None:
    if op.get_bind().dialect.name == 'mssql':
        # SQL Server names the column's default as a constraint, which must go first (5074).
        op.execute(
            'DECLARE @name sysname = (SELECT d.name FROM sys.default_constraints d '
            "JOIN sys.columns c ON c.default_object_id = d.object_id "
            "WHERE d.parent_object_id = OBJECT_ID('block_run') AND c.name = 'attempt'); "
            "IF @name IS NOT NULL EXEC('ALTER TABLE block_run DROP CONSTRAINT ' + @name)"
        )
    with op.batch_alter_table('block_run') as batch_op:
        batch_op.drop_column('attempt')
