"""Add scheduler_lease: which scheduler of a project runs, across hosts without Redis

Two schedulers on one database without Redis each advanced the other's runs; the file lock
covers one host only. A row per project, bumped by its holder, taken over by another only
after it stops changing (scheduler_lease.py).

Revision ID: f880c4624026
Revises: 548ed63960d4
Create Date: 2026-12-07

"""
import sqlalchemy as sa
from alembic import op

revision = 'f880c4624026'
down_revision = '548ed63960d4'
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        'scheduler_lease',
        sa.Column('id', sa.Integer(), nullable=False),
        sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.func.now(),
                  nullable=True),
        sa.Column('updated_at', sa.DateTime(timezone=True), server_default=sa.func.now(),
                  nullable=True),
        sa.Column('project', sa.String(length=255), nullable=False),
        sa.Column('holder', sa.String(length=255), nullable=False),
        sa.Column('version', sa.Integer(), nullable=False),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('project', name='uq_scheduler_lease_project'),
    )


def downgrade() -> None:
    op.drop_table('scheduler_lease')
