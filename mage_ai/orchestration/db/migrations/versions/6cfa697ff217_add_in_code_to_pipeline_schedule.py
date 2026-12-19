"""Add in_code to pipeline_schedule: the triggers read from triggers.yaml

A trigger removed from triggers.yaml (or renamed there, or left out of this instance by its
envs) stayed active in the database and kept running: the sync could not tell it from a
trigger made in the UI only (L-255). The sync marks each trigger it reads from the file,
and pauses a marked one whose entry is gone. NULL for triggers made before: they are marked
on the first sync that finds them in a file.

Revision ID: 6cfa697ff217
Revises: 41bd447afeb3
Create Date: 2026-12-19

"""
import sqlalchemy as sa
from alembic import op

revision = '6cfa697ff217'
down_revision = '41bd447afeb3'
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table('pipeline_schedule', schema=None) as batch_op:
        batch_op.add_column(sa.Column('in_code', sa.Boolean(), nullable=True))


def downgrade() -> None:
    with op.batch_alter_table('pipeline_schedule', schema=None) as batch_op:
        batch_op.drop_column('in_code')
