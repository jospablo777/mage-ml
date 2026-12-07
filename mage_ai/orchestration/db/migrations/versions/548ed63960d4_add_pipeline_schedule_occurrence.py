"""Add pipeline_schedule_occurrence: a trigger's occurrence taken by a scheduler

A trigger's run was created after a read found none for its execution date, so two
schedulers on one database (two hosts without Redis, a lock lost on a shared file system)
could both create it. The unique key (pipeline_schedule_id, execution_date) makes the
second claim fail; the claim is written in the run's transaction (I-950).

Revision ID: 548ed63960d4
Revises: f2a7c4d9b1e3
Create Date: 2026-12-07

"""
import sqlalchemy as sa
from alembic import op

revision = '548ed63960d4'
down_revision = 'f2a7c4d9b1e3'
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        'pipeline_schedule_occurrence',
        sa.Column('id', sa.Integer(), nullable=False),
        sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.func.now(),
                  nullable=True),
        sa.Column('updated_at', sa.DateTime(timezone=True), server_default=sa.func.now(),
                  nullable=True),
        sa.Column('pipeline_schedule_id', sa.Integer(), nullable=False),
        sa.Column('execution_date', sa.DateTime(timezone=True), nullable=False),
        sa.Column('pipeline_run_id', sa.Integer(), nullable=True),
        sa.Column('claimed_by', sa.String(length=255), nullable=True),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint(
            'pipeline_schedule_id', 'execution_date', name='uq_pipeline_schedule_occurrence',
        ),
    )


def downgrade() -> None:
    op.drop_table('pipeline_schedule_occurrence')
