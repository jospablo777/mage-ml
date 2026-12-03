"""Add queued_at to block_run

When the scheduler handed the block run to a worker, so a run's timeline tells the time
it waited for a worker from the time it ran (orchestration/run_timeline.py). The index on
completed_at keeps the Prometheus window query off a full scan of block_run.

Revision ID: e5b9c3a1f6d8
Revises: d2a7f4c8e913
Create Date: 2026-12-03 17:00:00.000000

"""
from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision = 'e5b9c3a1f6d8'
down_revision = 'd2a7f4c8e913'
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table('block_run', schema=None) as batch_op:
        batch_op.add_column(sa.Column('queued_at', sa.DateTime(timezone=True), nullable=True))
        batch_op.create_index('ix_block_run_completed_at', ['completed_at'], unique=False)


def downgrade() -> None:
    with op.batch_alter_table('block_run', schema=None) as batch_op:
        batch_op.drop_index('ix_block_run_completed_at')
        batch_op.drop_column('queued_at')
